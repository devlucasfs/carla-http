//! Finds who answers a path: `/users`, `/users/:id` or `/files/*rest`.

use std::collections::HashMap;

use percent_encoding::percent_decode_str;

use crate::{exchange::Services, methods::Method, pace::Pace};

#[derive(Clone, Copy)]
pub struct Target {
    pub services: Services,
    /* The services read the body by themselves, as it comes */
    pub streaming: bool,
    /* They don't block: they run in the thread of the connections */
    pub fast: bool,
    pub pace: &'static Pace,
}

/* A route lasts as long as the program, so that no request has to count who is using it: all the
   processors would be writing in the same place. */
fn forever(text: &str) -> &'static str { Box::leak(text.into()) }

pub type Params = Vec<(&'static str, String)>;

#[derive(Clone)]
enum Segment { Text(&'static str), Param(&'static str), Rest(&'static str) }

type Methods = Vec<(Method, Target)>;

#[derive(Clone, Default)]
pub struct Router {
    exact: HashMap<String, Methods>,
    /* In the order that they were added: the first that matches is the one */
    patterns: Vec<(String, Vec<Segment>, Methods)>,
}

pub enum Found {
    Target(Target, Params),
    /* The path exists, with these other methods */
    NotAllowed(Vec<&'static str>),
    Nothing,
}

impl Router {
    pub fn add(&mut self, method: Method, path: &str, target: Target) -> bool {
        let is_pattern = path.split('/').any(|part| part.starts_with(':') || part.starts_with('*'));
        let methods = if !is_pattern {
            self.exact.entry(path.to_owned()).or_default()
        } else if let Some(at) = self.patterns.iter().position(|(known, ..)| known == path) {
            &mut self.patterns[at].2
        } else {
            let segments: Vec<_> = path.split('/').map(|part| {
                if let Some(name) = part.strip_prefix(':') { Segment::Param(forever(name)) }
                else if let Some(name) = part.strip_prefix('*') { Segment::Rest(forever(name)) }
                else { Segment::Text(forever(part)) }
            }).collect();
            // `*rest` takes everything: nothing can come after it
            let last = segments.len() - 1;
            if segments[..last].iter().any(|part| matches!(part, Segment::Rest(_))) { return false; }
            self.patterns.push((path.to_owned(), segments, Vec::new()));
            &mut self.patterns.last_mut().unwrap().2
        };
        methods.retain(|(known, _)| *known != method);
        methods.push((method, target));
        true
    }

    pub fn find(&self, method: &str, path: &str) -> Found {
        let mut allowed = Vec::new();
        let exact = self.exact.get(path).map(|methods| (methods, Params::new()));
        let patterns = self.patterns.iter()
            .filter_map(|(_, segments, methods)| Some((methods, matches(segments, path)?)));

        for (methods, params) in exact.into_iter().chain(patterns) {
            let by = |name: &str| methods.iter().find(|(method, _)| method.as_str() == name);
            // The transport leaves the body out
            let found = by(method).or_else(|| if method == "HEAD" { by("GET") } else { None });
            if let Some((_, target)) = found { return Found::Target(*target, params); }
            allowed.extend(methods.iter().map(|(method, _)| method.as_str()));
        }
        if allowed.is_empty() { Found::Nothing } else { Found::NotAllowed(allowed) }
    }
}

fn matches(segments: &[Segment], path: &str) -> Option<Params> {
    let decode = |text: &str| Some(percent_decode_str(text).decode_utf8().ok()?.into_owned());
    let mut params = Params::new();
    let mut rest = Some(path);
    for segment in segments {
        let text = rest?;
        if let Segment::Rest(name) = segment {
            params.push((*name, decode(text)?));
            return Some(params);
        }
        let (part, after) = match text.split_once('/') {
            Some((part, after)) => (part, Some(after)),
            None => (text, None),
        };
        match segment {
            Segment::Text(wanted) if *wanted == part => {}
            Segment::Param(name) if !part.is_empty() => params.push((*name, decode(part)?)),
            _ => return None,
        }
        rest = after;
    }
    rest.is_none().then_some(params)
}

#[test]
fn patterns() {
    let mut router = Router::default();
    let target = |id: usize| Target { services: Services::new(vec![id]), streaming: false, fast: false, pace: Box::leak(Box::new(Pace::new())) };
    assert!(router.add(Method::GET, "/users/:id", target(1)));
    assert!(router.add(Method::GET, "/users/me", target(2)));
    assert!(router.add(Method::DELETE, "/users/:id", target(3)));
    assert!(router.add(Method::GET, "/a/:b/c/*rest", target(4)));
    assert!(!router.add(Method::GET, "/*all/x", target(5)));

    let find = |method: &str, path: &str| match router.find(method, path) {
        Found::Target(target, params) => (target.services.0[0],
            params.into_iter().map(|(name, value)| format!("{name}={value}")).collect::<Vec<_>>().join(" ")),
        Found::NotAllowed(methods) => (0, methods.join(" ")),
        Found::Nothing => (0, "nothing".to_owned()),
    };
    assert_eq!(find("GET", "/users/a%20b"), (1, "id=a b".into()));
    assert_eq!(find("GET", "/users/me"), (2, "".into()));
    assert_eq!(find("HEAD", "/users/7"), (1, "id=7".into()));
    // the exact one has no DELETE, but the pattern has
    assert_eq!(find("DELETE", "/users/me"), (3, "id=me".into()));
    assert_eq!(find("POST", "/users/7"), (0, "GET DELETE".into()));
    assert_eq!(find("GET", "/a/1/c/x/y"), (4, "b=1 rest=x/y".into()));
    assert_eq!(find("GET", "/a/1/c/"), (4, "b=1 rest=".into()));
    for path in ["/users/", "/users", "/users/1/2", "/a/1/c", "/users/%ff", ""] {
        assert_eq!(find("GET", path), (0, "nothing".into()), "{path}");
    }
}
