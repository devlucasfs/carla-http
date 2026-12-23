//! Giving a thread to a request costs more than everything else that is done for it, and most
//! services never wait. Each route is observed: after enough quick runs in threads it runs in
//! the thread of the connections, and goes back to the others as soon as it is slow or waits.
//!
//! A quick service may become slow, as when a database stops, and hold the thread that it is in.
//! That thread may be the one that listens to the network for all the others. So these runs never
//! take the last thread of the connections, and somebody watches them (`Seats`).

use std::{
    cell::{Cell, RefCell},
    ptr,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Ordering::{Relaxed, SeqCst}},
    },
    thread::Thread,
    time::{Duration, Instant},
};

const QUICK: Duration = Duration::from_micros(200);
const SLOW: Duration = Duration::from_millis(1);
/* A run may be slow by accident, as when it asks for memory at a bad moment. While a route is
   trusted, each millisecond of those is paid with this many, and it can owe up to `CREDIT`. */
const PRICE: u64 = 100;
const CREDIT: u64 = 400;
/* Before that, they are paid with what the quick runs in the same thread saved, in microseconds:
   giving a thread to each of them would have cost some times more. */
const SAVED: u64 = 5;
const MOST_SAVED: u64 = 5_000;
/* Quick runs before a route is trusted, and the most after it failed many times. One that isn't
   quick takes away `PENALTY` of them. */
const PROOF: u32 = 64;
const MOST_PROOF: u32 = 1 << 20; // times 64 it still fits
/* One that was trusted for this long doesn't need more of them, and later it is forgiven, all in
   milliseconds. One that held a thread for `GRAVE` needs many more. */
const ENOUGH: u64 = 100;
const GRAVE: Duration = Duration::from_millis(50);
const PENALTY: u32 = 32;
const FORGIVEN: u64 = 10_000;
/* How often the runs are watched, and for how long after the last one */
const WATCH: Duration = Duration::from_millis(5);
const REST: u32 = 200;
/* For who is only calculating, or without a processor, and not waiting */
const BUSY: u64 = 50;

pub struct Pace {
    trusted: AtomicBool,
    quick: AtomicU32,
    proof: AtomicU32,
    since: AtomicU64,
    /* When it will have paid for its slow runs */
    owes: AtomicU64,
}

/* In milliseconds, and never 0 */
fn since_start(at: Instant) -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    at.saturating_duration_since(*START.get_or_init(Instant::now)).as_millis() as u64 + 1
}

fn now() -> u64 { since_start(Instant::now()) }

/* With all the processors busy the system takes a thread out of one for some milliseconds, and
   that isn't the service being slow. So what counts is what it used and if it waited. */
struct Clock { start: Instant, used: Duration, waits: i64 }

#[cfg(target_os = "linux")]
fn usage() -> (Duration, i64) {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::zeroed();
    // SAFETY: it only fills `usage`, for which zeros are also valid
    let usage = unsafe { libc::getrusage(libc::RUSAGE_THREAD, usage.as_mut_ptr()); usage.assume_init() };
    let time = |time: libc::timeval| Duration::new(time.tv_sec as u64, time.tv_usec as u32 * 1000);
    (time(usage.ru_utime) + time(usage.ru_stime), usage.ru_nvcsw as i64)
}

impl Clock {
    #[cfg(target_os = "linux")]
    fn start() -> Self {
        let (used, waits) = usage();
        Self { start: Instant::now(), used, waits }
    }

    #[cfg(not(target_os = "linux"))]
    fn start() -> Self { Self { start: Instant::now(), used: Duration::ZERO, waits: 0 } }

    fn time(&self) -> Duration {
        let time = self.start.elapsed();
        #[cfg(target_os = "linux")]
        if time > QUICK {
            let (used, waits) = usage();
            if waits == self.waits { return used.saturating_sub(self.used); }
        }
        time
    }
}

/* Waiting for something, and not calculating or without a processor */
#[cfg(target_os = "linux")]
fn waits(thread: i32) -> bool {
    std::fs::read_to_string(format!("/proc/self/task/{thread}/stat")).ok()
        .and_then(|stat| Some(!stat.rsplit_once(") ")?.1.starts_with('R')))
        .unwrap_or(true)
}
#[cfg(not(target_os = "linux"))]
fn waits(_: i32) -> bool { true }

fn thread_id() -> i32 {
    #[cfg(target_os = "linux")]
    return unsafe { libc::gettid() };
    #[cfg(not(target_os = "linux"))]
    0
}

impl Pace {
    pub const fn new() -> Self {
        Self {
            trusted: AtomicBool::new(false),
            quick: AtomicU32::new(0),
            proof: AtomicU32::new(PROOF),
            since: AtomicU64::new(0),
            owes: AtomicU64::new(0),
        }
    }

    pub fn trusted(&self) -> bool { self.trusted.load(Relaxed) }

    fn ran(&self, time: Duration, waited: bool) {
        if waited { return self.distrust(); }
        if self.trusted() {
            if time > SLOW {
                let now = now();
                let owes = self.owes.load(Relaxed).max(now) + PRICE * time.as_millis() as u64;
                self.owes.store(owes, Relaxed);
                if owes > now + CREDIT { self.distrust(); }
            }
        } else if time > QUICK {
            let _ = self.quick.fetch_update(Relaxed, Relaxed, |quick| Some(quick.saturating_sub(PENALTY)));
        } else if self.quick.fetch_add(1, Relaxed) + 1 >= self.proof.load(Relaxed) {
            self.since.store(now(), Relaxed);
            self.trusted.store(true, Relaxed);
        }
    }

    fn distrust(&self) {
        self.quick.store(0, Relaxed);
        self.owes.store(0, Relaxed);
        if self.trusted.swap(false, Relaxed) {
            let kept = now().saturating_sub(self.since.load(Relaxed));
            let proof = self.proof.load(Relaxed);
            let more = if kept > FORGIVEN { PROOF } else if kept > ENOUGH { proof } else { proof * 4 };
            self.proof.store(more.min(MOST_PROOF), Relaxed);
        }
    }

    fn held(&self) {
        self.distrust();
        self.proof.store((self.proof.load(Relaxed) * 64).min(MOST_PROOF), Relaxed);
    }

    /// Runs the service in a thread for it.
    pub fn in_thread(&self, run: impl FnOnce()) {
        WAITED.set(false);
        let clock = Clock::start();
        run();
        self.ran(clock.time(), WAITED.get());
    }

    /// Runs the service in a thread of the connections, in a task of its own, after `take`.
    pub fn in_place(&'static self, seats: &'static Seats, run: impl FnOnce()) {
        WAITED.set(false);
        PLACE.set(Place::Borrowed);
        let clock = Clock::start();
        SEAT.with_borrow_mut(|seat| {
            let seat = seat.get_or_insert_with(|| seats.seat());
            seat.pace.store(ptr::from_ref(self).cast_mut(), Relaxed);
            // The order of this and of `resting` is what doesn't let a run go unwatched
            seat.since.store(since_start(clock.start), SeqCst);
        });
        if seats.resting.load(SeqCst) { seats.wake(); }
        run();
        stand_up();
        PLACE.set(Place::Thread);
        let (time, saved) = (clock.time(), SAVINGS.get());
        let cost = time.as_micros() as u64;
        if WAITED.get() || time <= SLOW || cost > saved {
            SAVINGS.set((saved + SAVED).min(MOST_SAVED));
            self.ran(time, WAITED.get());
        } else { SAVINGS.set(saved - cost); }
        if time > GRAVE && !WAITED.get() { self.held(); }
        seats.taken.fetch_sub(1, Relaxed);
    }
}

/* What a thread of the connections is running. Each one in its own line of the cache. */
#[repr(align(64))]
struct Seat {
    thread: i32,
    pace: AtomicPtr<Pace>,
    /* 0 when it isn't running a service */
    since: AtomicU64,
}

fn stand_up() {
    SEAT.with_borrow(|seat| if let Some(seat) = seat { seat.since.store(0, SeqCst); });
}

/// The threads of the connections that are running services that were trusted.
#[derive(Default)]
pub struct Seats {
    taken: AtomicUsize,
    limit: AtomicUsize,
    seats: Mutex<Vec<Arc<Seat>>>,
    watcher: Mutex<Option<Thread>>,
    resting: AtomicBool,
    closed: AtomicBool,
}

impl Seats {
    pub fn take(&self) -> bool {
        if self.taken.fetch_add(1, Relaxed) < self.limit.load(Relaxed) { return true; }
        self.taken.fetch_sub(1, Relaxed);
        false
    }

    fn seat(&self) -> Arc<Seat> {
        let seat = Arc::new(Seat { thread: thread_id(), pace: AtomicPtr::default(), since: AtomicU64::new(0) });
        self.seats.lock().unwrap().push(seat.clone());
        seat
    }

    #[cold]
    fn wake(&self) {
        if let Some(watcher) = &*self.watcher.lock().unwrap() { watcher.unpark(); }
    }

    /// Lets the services take a seat. Without a watcher they never do.
    pub fn open(&'static self, runtime: &tokio::runtime::Runtime) {
        let (handle, workers) = (runtime.handle().clone(), runtime.metrics().num_workers());
        let watcher = std::thread::Builder::new().name("carla-http-watch".into()).stack_size(64 * 1024)
            .spawn(move || self.watch(handle));
        let Ok(watcher) = watcher else { return };
        *self.watcher.lock().unwrap() = Some(watcher.thread().clone());
        self.limit.store(workers.saturating_sub(1), Relaxed);
    }

    pub fn close(&self) {
        self.limit.store(0, Relaxed);
        self.closed.store(true, SeqCst);
        self.wake();
    }

    fn watch(&self, runtime: tokio::runtime::Handle) {
        let mut quiet = 0;
        while !self.closed.load(SeqCst) {
            if quiet < REST { std::thread::sleep(WATCH); }
            else {
                self.resting.store(true, SeqCst);
                if !self.look(&runtime) && !self.closed.load(SeqCst) { std::thread::park(); }
                self.resting.store(false, SeqCst);
                quiet = 0;
                continue;
            }
            if self.look(&runtime) { quiet = 0; } else { quiet += 1; }
        }
    }

    /* Whether there is somebody running */
    fn look(&self, runtime: &tokio::runtime::Handle) -> bool {
        let (now, mut any, mut held) = (now(), false, false);
        self.seats.lock().unwrap().retain(|seat| {
            let since = seat.since.load(SeqCst);
            if since != 0 {
                any = true;
                let time = now.saturating_sub(since);
                if time >= WATCH.as_millis() as u64 && (time >= BUSY || waits(seat.thread)) {
                    let pace = seat.pace.load(Relaxed);
                    // Still the same run
                    if seat.since.load(SeqCst) == since {
                        held = true;
                        // SAFETY: a route is never freed
                        unsafe { &*pace }.ran(WATCH, true);
                    }
                }
            }
            // Its thread may have ended
            Arc::strong_count(seat) > 1
        });
        // Whoever comes to do nothing stays listening to the network, if nobody was
        if held { runtime.spawn(async {}); }
        any
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Place {
    /* Its own, or one of the program */
    Thread,
    /* Of the connections, by a route that is trusted */
    Borrowed,
    /* The same one, after it was given back */
    Returned,
    /* Of the connections, by a service that said that it never waits */
    Fast,
}

thread_local! {
    static PLACE: Cell<Place> = const { Cell::new(Place::Thread) };
    static WAITED: Cell<bool> = const { Cell::new(false) };
    static SAVINGS: Cell<u64> = const { Cell::new(0) };
    static SEAT: RefCell<Option<Arc<Seat>>> = const { RefCell::new(None) };
}

/// Runs a fast service in an async thread, where what would wait gives up instead.
pub fn without_blocking<T>(run: impl FnOnce() -> T) -> T {
    PLACE.set(Place::Fast);
    let result = run();
    PLACE.set(Place::Thread);
    result
}

/// Before anything that waits: false when it can't, in a fast service. A thread that was
/// borrowed from the connections is given back, and this one becomes only of the service.
pub fn can_block() -> bool {
    WAITED.set(true);
    match PLACE.get() {
        Place::Thread | Place::Returned => true,
        Place::Fast => false,
        Place::Borrowed => {
            PLACE.set(Place::Returned);
            stand_up();
            // Another thread takes the connections while this one is out
            tokio::task::block_in_place(|| {
                // That one comes from the same queue as this, and before it
                let (came, wait) = std::sync::mpsc::channel();
                tokio::task::spawn_blocking(move || came.send(()));
                // With all the threads taken nobody comes, and it goes on as it is
                let _ = wait.recv_timeout(Duration::from_millis(50));
                std::thread::sleep(Duration::from_millis(1));
                // In case that it was this one that listened to the network
                tokio::spawn(async {});
            });
            true
        }
    }
}

/// For what wakes up a task. Each thread of the connections has a queue, with a place that the
/// others can't take from: a task that waited there would wait for the service to end.
pub fn waking<T>(wake: impl FnOnce() -> T) -> T {
    match PLACE.get() {
        Place::Thread | Place::Fast => wake(),
        // It takes that place, so the one that was there goes to where the others can see it
        Place::Borrowed => { let result = wake(); tokio::spawn(async {}); result }
        // When nobody came in time, tokio gives the queue back to this thread, except in here
        Place::Returned => tokio::task::block_in_place(wake),
    }
}

#[test]
fn learns_and_forgets() {
    let pace = Pace::new();
    let run = |times: u32, time| for _ in 0..times { pace.ran(time, false); };
    run(PROOF - 1, QUICK);
    run(1, SLOW); // not quick
    run(PENALTY, QUICK);
    assert!(!pace.trusted());
    run(1, QUICK);
    assert!(pace.trusted());
    // an accident, and then too many
    run(1, SLOW * 2);
    assert!(pace.trusted());
    run(3, SLOW * 2);
    assert!(!pace.trusted());
    // the second time it is harder
    run(PROOF * 4 - 1, QUICK);
    assert!(!pace.trusted());
    run(1, QUICK);
    assert!(pace.trusted());
    // who says that it waits has no credit
    pace.ran(QUICK, true);
    assert!(!pace.trusted());

    let seats = Seats::default();
    assert!(!seats.take());
    seats.limit.store(3, Relaxed);
    assert!(seats.take() && seats.take() && seats.take() && !seats.take());
}
