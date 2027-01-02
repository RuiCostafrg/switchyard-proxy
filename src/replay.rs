//! Pair recorded exchanges, answer upstream calls from them and judge a replay.
//! This module does no I/O.
use crate::compare::{Compare, Outcome, Reply, covers};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    fmt,
};

/// Largest body the replay tools read, after decompression.
pub const MAX_BODY: usize = 64 << 20;

/// One recorded line, as the proxy sends it to CAPTURE_URL.
#[derive(Deserialize)]
struct Fixture {
    version: u32,
    request_id: String,
    hop: String,
    upstream: String,
    method: String,
    target: String,
    request_type: Option<String>,
    request_encoding: Option<String>,
    request_base64: String,
    status: u16,
    response_type: Option<String>,
    response_encoding: Option<String>,
    response_base64: String,
    recorded_at_us: u64,
    #[serde(default)]
    request_headers: Vec<(String, Option<String>)>,
    #[serde(default)]
    response_headers: Vec<(String, Option<String>)>,
}

/// A request or response without its first line.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Message {
    pub content_type: Option<String>,
    pub encoding: Option<String>,
    /// Other recorded headers, with lowercase names.
    pub headers: Vec<(String, String)>,
    /// Names the proxy was told to record, including absent headers.
    pub selected: Vec<String>,
    pub body: Vec<u8>,
}

impl Message {
    fn recorded(
        content_type: Option<String>,
        encoding: Option<String>,
        pairs: Vec<(String, Option<String>)>,
        body: &str,
    ) -> Result<Self, String> {
        let mut selected: Vec<_> = pairs.iter().map(|(name, _)| name.clone()).collect();
        selected.dedup();
        let present = |(name, value): (String, Option<String>)| Some((name, value?));
        Ok(Self {
            content_type,
            encoding,
            headers: pairs.into_iter().filter_map(present).collect(),
            selected,
            body: STANDARD.decode(body).map_err(|e| e.to_string())?,
        })
    }

    fn values(&self, name: &str) -> Vec<&str> {
        let same = self.headers.iter().filter(|(n, _)| n == name);
        same.map(|(_, value)| value.as_str()).collect()
    }

    /// Every header to send with this message.
    pub fn all_headers(&self) -> Vec<(&str, &str)> {
        let fixed = [
            ("content-type", &self.content_type),
            ("content-encoding", &self.encoding),
        ];
        let fixed = fixed
            .into_iter()
            .filter_map(|(name, value)| Some((name, value.as_deref()?)));
        let rest = self
            .headers
            .iter()
            .map(|(name, value)| (name.as_str(), value.as_str()))
            .filter(|(name, _)| {
                // The HTTP library sets the length. The others are sent above.
                !["content-type", "content-encoding", "content-length"].contains(name)
            });
        fixed.chain(rest).collect()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Exchange {
    pub id: String,
    pub hop: String,
    /// Which service answered, A or B.
    pub upstream: String,
    pub at_us: u64,
    pub method: String,
    pub target: String,
    pub request: Message,
    pub status: u16,
    pub response: Message,
}

/// Parse one recorded line.
pub fn parse(line: &str) -> Result<Exchange, String> {
    let f: Fixture = serde_json::from_str(line)
        .map_err(|e| format!("{e}. Replay needs every field under its own name"))?;
    if f.version != 1 {
        return Err(format!("unsupported recording version {}", f.version));
    }
    Ok(Exchange {
        request: Message::recorded(
            f.request_type,
            f.request_encoding,
            f.request_headers,
            &f.request_base64,
        )?,
        response: Message::recorded(
            f.response_type,
            f.response_encoding,
            f.response_headers,
            &f.response_base64,
        )?,
        id: f.request_id,
        hop: f.hop,
        upstream: f.upstream,
        at_us: f.recorded_at_us,
        method: f.method,
        target: f.target,
        status: f.status,
    })
}

/// The path without the query, which may hold personal data.
pub fn path(target: &str) -> &str {
    target.split('?').next().unwrap_or_default()
}

pub(crate) fn media_type(value: &str) -> String {
    let essence = value.split(';').next().unwrap_or_default();
    essence.trim().to_ascii_lowercase()
}

/// Decoded query parameters.
pub(crate) fn pairs(query: &str) -> Vec<(String, String)> {
    let mut url = reqwest::Url::parse("http://localhost/").expect("constant URL");
    url.set_query(Some(query));
    url.query_pairs().into_owned().collect()
}

/// Frameworks may order or escape parameters differently. The order of
/// repeated names is kept, because it can carry meaning.
fn same_target(a: &str, b: &str) -> bool {
    let parts = |target: &str| {
        let mut query = pairs(target.split_once('?').map_or("", |(_, q)| q));
        query.sort_by(|a, b| a.0.cmp(&b.0));
        query
    };
    a == b || (path(a) == path(b) && parts(a) == parts(b))
}

/// Differences that a person has accepted.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    hop: String,
    /// Request path to match, with everything below it. `*` matches one segment.
    #[serde(default)]
    path: String,
    ignore: Vec<String>,
    reason: String,
}

#[derive(Default)]
pub struct Rules(Vec<Rule>);

impl Rules {
    pub fn parse(raw: &str, hops: &[&str]) -> Result<Self, String> {
        let rules: Vec<Rule> = serde_json::from_str(raw).map_err(|e| e.to_string())?;
        for (i, rule) in rules.iter().enumerate() {
            let problem = if !hops.contains(&rule.hop.as_str()) {
                "names an unknown hop"
            } else if !rule.path.is_empty() && !rule.path.starts_with('/') {
                "needs a path that starts with /"
            } else if rule.ignore.is_empty() || Compare::new(rule.ignore.clone()).invalid() {
                "needs valid JSON Pointers in ignore"
            } else if rule.reason.trim().is_empty() {
                "needs a reason"
            } else {
                continue;
            };
            return Err(format!("rule {} {problem}", i + 1));
        }
        Ok(Self(rules))
    }

    fn compare(&self, hop: &str, target: &str) -> Compare {
        let matching = self
            .0
            .iter()
            .filter(|r| r.hop == hop && covers(&r.path, path(target)));
        Compare::new(matching.flat_map(|r| r.ignore.clone()).collect())
    }
}

/// One way in which the replay differed from the recording.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Problem {
    pub kind: &'static str,
    /// The upstream call concerned. None for the response to the client.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call: Option<String>,
    /// JSON Pointers. An empty one names the whole body.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl fmt::Display for Problem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.kind.replace('_', " "))?;
        if let Some(call) = &self.call {
            write!(f, ", {call}")?;
        }
        if let Some(detail) = &self.detail {
            write!(f, ": {detail}")?;
        }
        if !self.paths.is_empty() {
            let names = self.paths.iter().map(|p| match p.as_str() {
                "" => "the whole body",
                path => path,
            });
            write!(f, " at {}", names.collect::<Vec<_>>().join(", "))?;
        }
        Ok(())
    }
}

/// Compare two messages. `kind` names a body difference.
fn differences(rules: &Compare, kind: &'static str, old: &Message, new: &Message) -> Vec<Problem> {
    let mut problems = Vec::new();
    let of = |m: &Message| m.content_type.as_deref().map(media_type);
    if of(old) != of(new) {
        let name = |m| of(m).unwrap_or_else(|| "none".into());
        problems.push(Problem {
            kind: "content_type",
            detail: Some(format!("{} became {}", name(old), name(new))),
            ..Default::default()
        });
    }
    let reply = |m: &Message| Reply {
        status: 0,
        encoding: m.encoding.clone(),
        body: Some(m.body.clone()),
    };
    match rules.compare(&reply(old), &reply(new), MAX_BODY) {
        Outcome::Match => {}
        Outcome::Mismatch { paths, .. } => problems.push(Problem {
            kind,
            paths,
            ..Default::default()
        }),
        // Something that was never compared must not pass.
        Outcome::Skipped(reason) => problems.push(Problem {
            kind: "not_compared",
            detail: Some(reason.into()),
            ..Default::default()
        }),
    }
    let changed = old.selected.iter();
    let changed = changed.filter(|name| old.values(name) != new.values(name));
    problems.extend(changed.map(|name| Problem {
        kind: "header",
        detail: Some(name.clone()),
        ..Default::default()
    }));
    problems
}

/// A recorded request with the upstream calls it caused, replayed once.
#[derive(Debug)]
pub struct Session {
    pub entry: Exchange,
    calls: Vec<(Exchange, bool)>,
    problems: Vec<Problem>,
}

/// What the new service answered: a status and a message, or why it did not.
pub type Answer = Result<(u16, Message), String>;

impl Session {
    /// Find the recorded answer for an upstream call. Each one is used once.
    pub fn answer(
        &mut self,
        rules: &Rules,
        hop: &str,
        method: &str,
        target: &str,
        request: &Message,
    ) -> Option<&Exchange> {
        let compare = rules.compare(hop, target);
        let mut best: Option<(usize, Vec<Problem>)> = None;
        for (i, (call, used)) in self.calls.iter().enumerate() {
            if *used
                || call.hop != hop
                || call.method != method
                || !same_target(&call.target, target)
            {
                continue;
            }
            let found = differences(&compare, "changed_body", &call.request, request);
            let exact = found.is_empty();
            if exact || best.is_none() {
                best = Some((i, found));
            }
            if exact {
                break;
            }
        }
        let name = Some(call_name(hop, method, target));
        let Some((i, found)) = best else {
            self.problems.push(Problem {
                kind: "unexpected_call",
                call: name,
                ..Default::default()
            });
            return None;
        };
        self.problems.extend(found.into_iter().map(|p| Problem {
            call: name.clone(),
            ..p
        }));
        self.calls[i].1 = true;
        Some(&self.calls[i].0)
    }

    /// Every difference, once the service has answered and its calls are in.
    pub fn verdict(&self, rules: &Rules, answer: &Answer) -> Vec<Problem> {
        let mut problems = Vec::new();
        match answer {
            Err(reason) => problems.push(Problem {
                kind: "no_response",
                detail: Some(reason.clone()),
                ..Default::default()
            }),
            Ok((status, message)) => {
                if *status != self.entry.status {
                    problems.push(Problem {
                        kind: "status",
                        detail: Some(format!("{} became {status}", self.entry.status)),
                        ..Default::default()
                    });
                }
                let compare = rules.compare(&self.entry.hop, &self.entry.target);
                let old = &self.entry.response;
                problems.extend(differences(&compare, "body", old, message));
            }
        }
        problems.extend(self.problems.iter().cloned());
        let missing = self.calls.iter().filter(|(_, used)| !used);
        problems.extend(missing.map(|(call, _)| Problem {
            kind: "missing_call",
            call: Some(call_name(&call.hop, &call.method, &call.target)),
            ..Default::default()
        }));
        problems
    }
}

fn call_name(hop: &str, method: &str, target: &str) -> String {
    format!("{hop} {method} {}", path(target))
}

#[derive(Debug)]
pub struct Plan {
    pub sessions: Vec<Session>,
    /// Recorded exchanges left out, counted by reason.
    pub skipped: BTreeMap<&'static str, usize>,
}

/// Group exchanges into sessions by request ID, oldest first.
pub fn plan(
    mut exchanges: Vec<Exchange>,
    entry: &str,
    upstreams: &[&str],
    writes: bool,
) -> Result<Plan, String> {
    exchanges.sort_by_key(|e| e.at_us);
    let mut entries: Vec<Exchange> = Vec::new();
    let mut calls: HashMap<String, Vec<(Exchange, bool)>> = HashMap::new();
    let mut seen: HashMap<String, usize> = HashMap::new();
    for exchange in exchanges {
        if exchange.hop == entry {
            *seen.entry(exchange.id.clone()).or_default() += 1;
            entries.push(exchange);
        } else if upstreams.contains(&exchange.hop.as_str()) {
            let id = exchange.id.clone();
            calls.entry(id).or_default().push((exchange, false));
        } else {
            return Err(format!(
                "recordings contain calls to {0}. Add --upstream {0}=ADDRESS",
                exchange.hop
            ));
        }
    }
    let mut skipped = BTreeMap::new();
    let mut sessions = Vec::new();
    for entry in entries {
        let own = calls.remove(&entry.id).unwrap_or_default();
        let reason = if seen[&entry.id] > 1 {
            "request ID used more than once"
        } else if entry.upstream != "A" {
            "answered by B, so it shows nothing about A"
        } else if !writes && !matches!(entry.method.as_str(), "GET" | "HEAD" | "OPTIONS") {
            "write request, needs --allow-writes"
        } else {
            sessions.push(Session {
                entry,
                calls: own,
                problems: Vec::new(),
            });
            continue;
        };
        *skipped.entry(reason).or_default() += 1;
    }
    let orphans: usize = calls.values().map(Vec::len).sum();
    if orphans > 0 {
        skipped.insert("upstream call without its request", orphans);
    }
    Ok(Plan { sessions, skipped })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn message(body: &str) -> Message {
        Message {
            content_type: Some("application/json".into()),
            body: body.into(),
            ..Default::default()
        }
    }

    fn exchange(
        id: &str,
        hop: &str,
        method: &str,
        target: &str,
        sent: &str,
        got: &str,
    ) -> Exchange {
        Exchange {
            id: id.into(),
            hop: hop.into(),
            upstream: "A".into(),
            at_us: 1,
            method: method.into(),
            target: target.into(),
            request: message(sent),
            status: 200,
            response: message(got),
        }
    }

    fn session(calls: &[(&str, &str, &str)]) -> Session {
        let mut all = vec![exchange("1", "edge", "GET", "/cart", "", r#"{"total":5}"#)];
        all.extend(
            calls
                .iter()
                .map(|(target, sent, got)| exchange("1", "tax", "POST", target, sent, got)),
        );
        let mut plan = plan(all, "edge", &["tax"], false).unwrap();
        assert!(plan.skipped.is_empty());
        plan.sessions.remove(0)
    }

    fn good() -> Answer {
        Ok((200, message(r#"{"total":5}"#)))
    }

    fn shown(session: &Session, rules: &Rules, answer: &Answer) -> Vec<String> {
        let problems = session.verdict(rules, answer);
        problems.iter().map(ToString::to_string).collect()
    }

    fn rules(raw: serde_json::Value) -> Result<Rules, String> {
        Rules::parse(&raw.to_string(), &["edge", "tax"])
    }

    #[test]
    fn parses_a_recorded_line() {
        let mut line = json!({
            "version": 1, "request_id": "1", "hop": "edge", "upstream": "A", "method": "GET",
            "target": "/a?b=c", "request_type": null, "request_encoding": null,
            "request_base64": "", "status": 302, "response_type": "text/plain",
            "response_encoding": "gzip", "response_base64": "QQ==", "recorded_at_us": 7,
            "request_headers": [["accept", "x"]], "response_headers": [["etag", null], ["location", "/b"], ["location", "/c"]]
        });
        let e = parse(&line.to_string()).unwrap();
        assert_eq!((e.status, e.at_us, e.target.as_str()), (302, 7, "/a?b=c"));
        assert_eq!(e.request.all_headers(), [("accept", "x")]);
        assert_eq!(e.response.body, b"A");
        assert_eq!(
            e.response.all_headers(),
            [
                ("content-type", "text/plain"),
                ("content-encoding", "gzip"),
                ("location", "/b"),
                ("location", "/c")
            ]
        );
        assert_eq!(e.response.selected, ["etag", "location"]);
        line["response_base64"] = "?".into();
        assert!(parse(&line.to_string()).is_err());
        line["version"] = 2.into();
        assert!(parse(&line.to_string()).unwrap_err().contains("version 2"));
        line["status"] = serde_json::Value::Null;
        assert!(parse(&line.to_string()).unwrap_err().contains("own name"));
    }

    #[test]
    fn headers_the_library_or_message_sets_are_sent_once() {
        let m = Message {
            headers: ["content-type", "content-encoding", "content-length", "x"]
                .map(|n| (n.to_owned(), "1".to_owned()))
                .into(),
            ..message("")
        };
        assert_eq!(
            m.all_headers(),
            [("content-type", "application/json"), ("x", "1")]
        );
    }

    #[test]
    fn identical_replay_passes() {
        let mut s = session(&[("/tax", r#"{"a":1}"#, "one")]);
        let rules = Rules::default();
        let served = s.answer(&rules, "tax", "POST", "/tax", &message(r#"{ "a": 1.0 }"#));
        assert_eq!(served.unwrap().response.body, b"one");
        assert!(s.verdict(&rules, &good()).is_empty());
    }

    #[test]
    fn repeated_calls_are_answered_by_body_then_in_order() {
        let mut s = session(&[("/t", "1", "one"), ("/t", "2", "two"), ("/t", "2", "three")]);
        let rules = Rules::default();
        for (sent, got) in [("2", "two"), ("2", "three"), ("1", "one")] {
            let served = s.answer(&rules, "tax", "POST", "/t", &message(sent));
            assert_eq!(served.unwrap().response.body, got.as_bytes());
        }
        assert!(s.verdict(&rules, &good()).is_empty());
        assert!(
            s.answer(&rules, "tax", "POST", "/t", &message("2"))
                .is_none()
        );
        assert_eq!(shown(&s, &rules, &good()), ["unexpected call, tax POST /t"]);
    }

    #[test]
    fn changed_missing_and_unexpected_calls_are_named_without_the_query() {
        let mut s = session(&[("/t?u=me", r#"{"a":1}"#, "one"), ("/late", "", "")]);
        let rules = Rules::default();
        let served = s.answer(&rules, "tax", "POST", "/t?u=me", &message(r#"{"a":2}"#));
        assert_eq!(served.unwrap().response.body, b"one");
        for (hop, method, target) in [
            ("tax", "GET", "/late"),
            ("mail", "POST", "/late"),
            ("tax", "POST", "/late?u=me"),
        ] {
            assert!(
                s.answer(&rules, hop, method, target, &message(""))
                    .is_none()
            );
        }
        assert_eq!(
            shown(&s, &rules, &good()),
            [
                "changed body, tax POST /t at /a",
                "unexpected call, tax GET /late",
                "unexpected call, mail POST /late",
                "unexpected call, tax POST /late",
                "missing call, tax POST /late",
            ]
        );
    }

    #[test]
    fn recorded_call_headers_must_match() {
        let mut s = session(&[("/t", "1", "one"), ("/t", "1", "two")]);
        for ((call, _), value) in s.calls.iter_mut().zip(["a", "b"]) {
            call.request.headers = vec![("x-version".into(), value.into())];
            call.request.selected = vec!["x-version".into()];
        }
        let rules = Rules::default();
        let mut sent = message("1");
        sent.headers = vec![("x-version".into(), "b".into())];
        let served = s.answer(&rules, "tax", "POST", "/t", &sent);
        assert_eq!(served.unwrap().response.body, b"two");
        sent.headers.clear();
        s.answer(&rules, "tax", "POST", "/t", &sent);
        assert_eq!(
            shown(&s, &rules, &good()),
            ["header, tax POST /t: x-version"]
        );
    }

    #[test]
    fn response_differences_are_reported() {
        let mut s = session(&[]);
        s.entry.response.headers = ["location", "x-tag", "x-tag"]
            .map(|n| (n.to_owned(), "1".to_owned()))
            .into();
        s.entry.response.selected = ["etag", "location", "x-tag"].map(String::from).into();
        let mut other = message("<p>");
        other.content_type = Some("TEXT/html; charset=utf-8".into());
        // One value of x-tag is gone, etag is new, and date was never recorded.
        other.headers = ["x-tag", "location", "etag", "date"]
            .map(|n| (n.to_owned(), "1".to_owned()))
            .into();
        let rules = Rules::default();
        assert_eq!(
            shown(&s, &rules, &Ok((500, other.clone()))),
            [
                "status: 200 became 500",
                "content type: application/json became text/html",
                "body at the whole body",
                "header: etag",
                "header: x-tag",
            ]
        );
        other.content_type = None;
        other.encoding = Some("br".into());
        assert_eq!(
            shown(&s, &rules, &Ok((200, other))),
            [
                "content type: application/json became none",
                "not compared: unsupported_encoding",
                "header: etag",
                "header: x-tag",
            ]
        );
        assert_eq!(
            shown(&s, &rules, &Err("timeout".into())),
            ["no response: timeout"]
        );
    }

    #[test]
    fn media_type_parameters_do_not_matter() {
        let s = session(&[]);
        let mut same = message(r#"{"total":5}"#);
        same.content_type = Some("Application/JSON; charset=utf-8".into());
        assert!(s.verdict(&Rules::default(), &Ok((200, same))).is_empty());
    }

    #[test]
    fn targets_match_across_parameter_order_and_escaping() {
        assert!(same_target("/a?x=1&y=%2F", "/a?y=/&x=1"));
        assert!(same_target("/a", "/a?"));
        for other in ["/b?x=1&x=2", "/a?x=2&x=1", "/a?x=1", "/a"] {
            assert!(!same_target("/a?x=1&x=2", other), "{other}");
        }
    }

    #[test]
    fn rules_apply_to_their_hop_and_path_only() {
        let rule = |hop: &str, path: &str| {
            rules(json!([{"hop":hop,"path":path,"ignore":["/total"],"reason":"clock"}])).unwrap()
        };
        let s = session(&[]);
        let changed = Ok((200, message(r#"{"total":6}"#)));
        for (hop, path, passes) in [
            ("edge", "", true),
            ("edge", "/cart", true),
            ("edge", "/*", true),
            ("edge", "/car", false),
            ("edge", "/cart/1", false),
            ("tax", "", false),
        ] {
            let found = s.verdict(&rule(hop, path), &changed);
            assert_eq!(found.is_empty(), passes, "{hop} {path}");
        }
        let mut s = session(&[("/t", r#"{"total":1}"#, "")]);
        let tax = rule("tax", "/t");
        s.answer(&tax, "tax", "POST", "/t?", &message(r#"{"total":2}"#));
        assert!(s.verdict(&tax, &good()).is_empty());
    }

    #[test]
    fn invalid_rules_are_refused() {
        for (hop, path, ignore, reason, error) in [
            (
                "mail",
                "",
                json!(["/a"]),
                "x",
                "rule 1 names an unknown hop",
            ),
            ("tax", "a", json!(["/a"]), "x", "rule 1 needs a path"),
            ("tax", "/a", json!(["a"]), "x", "rule 1 needs valid JSON"),
            ("tax", "/a", json!([]), "x", "rule 1 needs valid JSON"),
            ("tax", "/a", json!(["/a"]), " ", "rule 1 needs a reason"),
        ] {
            let raw = json!([{"hop":hop,"path":path,"ignore":ignore,"reason":reason}]);
            assert!(rules(raw).err().unwrap().starts_with(error), "{error}");
        }
        assert!(rules(json!([{"hop":"tax","ignore":["/a"]}])).is_err());
    }

    #[test]
    fn plan_orders_requests_and_explains_what_it_leaves_out() {
        let edge = |id: &str, method: &str| exchange(id, "edge", method, "/", "", "");
        let mut later = edge("later", "HEAD");
        later.at_us = 9;
        let mut by_b = edge("b", "GET");
        by_b.upstream = "B".into();
        let all = vec![
            later,
            edge("first", "OPTIONS"),
            edge("write", "POST"),
            by_b,
            edge("twice", "GET"),
            edge("twice", "GET"),
            exchange("write", "tax", "GET", "/", "", ""),
            exchange("lost", "tax", "GET", "/", "", ""),
            exchange("lost", "tax", "GET", "/", "", ""),
        ];
        let ids = |plan: &Plan| -> Vec<String> {
            plan.sessions.iter().map(|s| s.entry.id.clone()).collect()
        };
        let reads = plan(all.clone(), "edge", &["tax"], false).unwrap();
        assert_eq!(ids(&reads), ["first", "later"]);
        assert_eq!(
            reads.skipped,
            BTreeMap::from([
                ("request ID used more than once", 2),
                ("answered by B, so it shows nothing about A", 1),
                ("write request, needs --allow-writes", 1),
                ("upstream call without its request", 2),
            ])
        );
        let writes = plan(all.clone(), "edge", &["tax"], true).unwrap();
        assert_eq!(ids(&writes), ["first", "write", "later"]);
        let error = plan(all, "edge", &[], true).unwrap_err();
        assert!(error.contains("--upstream tax=ADDRESS"), "{error}");
    }
}
