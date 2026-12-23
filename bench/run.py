#!/usr/bin/env python3
"""Carla, axum, Go, Node, Bun and Python answering the same requests: python3 run.py [--rounds N] [--seconds S]
[--only carla go ...] [--tests h1 h2 ...] [--route users|hello] [--json file]

The server gets half of the cores and the load generator the other half. For each run: requests
per second, latency, CPU of the server (also for each request, which holds even when it is the
generator that can't give more), and memory before and at the peak."""
import argparse, collections, json, os, pathlib, signal, statistics, subprocess, sys, threading, time

here = pathlib.Path(__file__).parent / "build"
SERVER, CLIENT = "0-2,6-8", "3-5,9-11"
TICK = os.sysconf("SC_CLK_TCK")

def node(program, workers): return lambda kind: [program, "../node/main.js", "tls" if kind != "h1" else "h1", port(kind != "h1"), str(workers)]

def bun(workers):
    def command(kind):
        # its `cluster` can't share a port with TLS, but separate processes can
        if kind == "h2" and workers > 1:
            one = "bun ../node/main.js tls 4002 0"
            return ["sh", "-c", f"{' & '.join([one] * workers)} & wait"]
        if kind == "h2": return node("bun", workers)(kind)
        return ["bun", "../bun/main.js", kind, port(kind != "h1"), str(workers)]
    return command

def python(workers):
    """The usual server for each protocol: no one of them has the three"""
    n, tls = str(workers), ["--certfile", "cert.pem", "--keyfile", "key.pem"]
    return lambda kind: {
        "h1": ["python/bin/uvicorn", "app:app", "--app-dir", "../python", "--port", "4001", "--workers", n,
               "--loop", "uvloop", "--http", "httptools", "--no-access-log", "--log-level", "warning", "--lifespan", "off"],
        "h2": ["python/bin/granian", "--interface", "asginl", "--working-dir", "../python", "--port", "4002", "--workers", n,
               "--http", "2", "--ssl-certificate", "cert.pem", "--ssl-keyfile", "key.pem", "--no-ws", "--log-level", "warning", "app:app"],
        "h3": ["python/bin/hypercorn", "app:app", "--workers", n, "--worker-class", "uvloop",
               "--bind", "127.0.0.1:4002", "--quic-bind", "127.0.0.1:4002", *tls],
    }[kind]

SERVERS = {
    "carla":  lambda kind: ["./carla-tls"] if kind != "h1" else ["./carla-h1"],
    # with `add_service`: a thread for each request, and not `add_fast_service`
    "carla thr": lambda kind: ["./carla-tls"] if kind != "h1" else ["./carla-h1"],
    "axum":   lambda kind: ["./axum", kind, port(kind != "h1")],
    "go":     lambda kind: ["./go", "tls" if kind != "h1" else "h1", port(kind != "h1")],
    "node":      node("node", 1),
    "node x6":   node("node", 6),
    "bun":       bun(1),
    "bun x6":    bun(6),
    "python":    python(1),
    "python x6": python(6),
}
# protocol, connections, requests in flight on each
TESTS = {"h1": ("h1", 512, 1), "h1-pipeline": ("h1", 64, 16), "h2": ("h2", 24, 64), "h3": ("h3", 24, 16)}
ROUTES = {"users": ("/users/7?page=2", "user 7 page 2"), "hello": ("/hello", "hello")}

def port(tls): return "4002" if tls else "4001"

def family(pid):
    found, todo = [], [pid]
    while todo:
        pid = todo.pop()
        try: children = [c for t in pathlib.Path(f"/proc/{pid}/task").iterdir() for c in (t / "children").read_text().split()]
        except OSError: continue
        found.append(pid); todo += children
    return found

def cpu(pids):
    total = 0
    for pid in pids:
        try: fields = pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        except OSError: continue
        total += int(fields[11]) + int(fields[12])
    return total / TICK

def memory(pids):
    """PSS: what several processes share is counted once"""
    total = 0
    for pid in pids:
        # a helper that ended, or that is ending, has no memory
        try: lines = pathlib.Path(f"/proc/{pid}/smaps_rollup").read_text().splitlines()
        except OSError: continue
        for line in lines:
            if line.startswith("Pss:"): total += int(line.split()[1])
    return total / 1024

def run(name, test, route, seconds):
    kind, connections, flight = TESTS[test]
    # with more, hypercorn leaves connections without an answer
    if kind == "h3" and name == "python": connections, flight = 4, 4
    tls = kind != "h1"
    server = subprocess.Popen(["taskset", "-c", SERVER, *SERVERS[name](kind)], cwd=here,
        env={**os.environ, "LD_LIBRARY_PATH": "../../tests/libs", "PYTHONPATH": "../python"}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    try:
        time.sleep(0.4 if name.startswith(("carla", "go", "axum")) else 2 if "python" in name else 1)
        pids = family(server.pid)
        idle = memory(pids)
        path, body = ROUTES[route]
        if name == "carla thr": path = "/slow" + path
        load = subprocess.Popen(["taskset", "-c", CLIENT, "./load", kind, port(tls), path, body,
            str(connections), str(flight), str(seconds)], cwd=here, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        assert load.stdout.readline() == "start\n", load.stderr.read()
        assert server.poll() is None, f"{name} ended by itself"
        pids = family(server.pid)
        before, used, start = cpu(pids), cpu([load.pid]), time.time()
        peak, over = [idle], threading.Event()
        def watch():
            while not over.wait(0.25): peak.append(memory(pids))
        watcher = threading.Thread(target=watch); watcher.start()
        assert load.stdout.readline() == "end\n"
        wall = time.time() - start
        spent, used = cpu(pids) - before, cpu([load.pid]) - used
        over.set(); watcher.join()
        rate, errors, *times = map(int, load.stdout.readline().split())
        return dict(rate=rate, errors=errors, p50=times[0], p99=times[1], p999=times[2],
            cpu=spent / wall * 100, each=spent / wall / max(rate, 1) * 1e6, client=used / wall * 100, idle=idle, peak=max(peak))
    finally:
        # with its workers: they are in a session of their own
        os.killpg(server.pid, signal.SIGKILL); server.wait()
        time.sleep(0.3)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--seconds", type=float, default=3)
    parser.add_argument("--only", nargs="*", default=list(SERVERS))
    parser.add_argument("--tests", nargs="*", default=list(TESTS))
    parser.add_argument("--route", default="users")
    parser.add_argument("--json")
    options = parser.parse_args()
    results = collections.defaultdict(list)
    for _ in range(options.rounds):   # interleaved: noise from the machine reaches all of them
        for test in options.tests:
            for name in options.only:
                # Node has no HTTP/3 server, and the workers of hypercorn take the packets of
                # each other's connections
                if test == "h3" and ("node" in name or name == "python x6"): continue
                result = run(name, test, options.route, options.seconds)
                print(f"{test} {name}: {result['rate']}/s, {result['errors']} errors", file=sys.stderr, flush=True)
                results[test, name].append(result)
    print(f"{'test':12}{'server':10}{'req/s':>9}{'errors':>7}{'p50 ms':>8}{'p99 ms':>8}{'p99.9':>8}"
          f"{'CPU %':>7}{'us/req':>8}{'load %':>7}{'RAM':>7}{'peak MB':>8}")
    middle = {}
    for (test, name), runs in results.items():
        m = {key: statistics.median(r[key] for r in runs) for key in runs[0]}
        m["errors"] = sum(r["errors"] for r in runs)
        middle[f"{test}/{name}"] = m
        print(f"{test:12}{name:10}{m['rate']:9.0f}{m['errors']:7}{m['p50']/1000:8.2f}{m['p99']/1000:8.2f}{m['p999']/1000:8.2f}"
              f"{m['cpu']:7.0f}{m['each']:8.2f}{m['client']:7.0f}{m['idle']:7.1f}{m['peak']:8.1f}")
    if options.json: pathlib.Path(options.json).write_text(json.dumps(middle, indent=1))
