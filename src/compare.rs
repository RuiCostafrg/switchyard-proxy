//! Compare a primary response with its shadow copy.
use serde::Deserialize;
use serde_json::Value;
use std::{borrow::Cow, io::Read};

/// Differing paths reported per mismatch.
pub const MAX_PATHS: usize = 20;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Compare {
    /// JSON Pointers to skip with everything below them. `*` matches one segment.
    ignore: Vec<String>,
}

pub struct Reply {
    pub status: u16,
    pub encoding: Option<String>,
    /// None when the body exceeded the buffering limit.
    pub body: Option<Vec<u8>>,
}

#[derive(Debug, PartialEq)]
pub enum Outcome {
    Match,
    Mismatch {
        /// None when the statuses differ but the bodies could not be compared.
        body_match: Option<bool>,
        paths: Vec<String>,
        truncated: bool,
    },
    Skipped(&'static str),
}

/// True when `pattern` names `path` or something above it. `*` matches one segment.
pub(crate) fn covers(pattern: &str, path: &str) -> bool {
    let mut segments = path.split('/');
    pattern
        .split('/')
        .all(|want| segments.next().is_some_and(|s| want == "*" || want == s))
}

impl Compare {
    pub(crate) fn new(ignore: Vec<String>) -> Self {
        Self { ignore }
    }

    pub(crate) fn invalid(&self) -> bool {
        self.ignore.iter().any(|p| {
            // The empty pointer skips the whole body, leaving the status check.
            let absolute = p.is_empty() || p.starts_with('/');
            !absolute || p.split('~').skip(1).any(|s| !s.starts_with(['0', '1']))
        })
    }

    /// `limit` bounds each body after decompression.
    pub fn compare(&self, primary: &Reply, shadow: &Reply, limit: usize) -> Outcome {
        let same_status = primary.status == shadow.status;
        match self.differences(primary, shadow, limit) {
            Ok(paths) if same_status && paths.is_empty() => Outcome::Match,
            Err(reason) if same_status => Outcome::Skipped(reason),
            Ok(mut paths) => {
                let body_match = Some(paths.is_empty());
                let truncated = paths.len() > MAX_PATHS;
                paths.truncate(MAX_PATHS);
                Outcome::Mismatch {
                    body_match,
                    paths,
                    truncated,
                }
            }
            Err(_) => Outcome::Mismatch {
                body_match: None,
                paths: Vec::new(),
                truncated: false,
            },
        }
    }

    fn differences(
        &self,
        primary: &Reply,
        shadow: &Reply,
        limit: usize,
    ) -> Result<Vec<String>, &'static str> {
        let (Some(a), Some(b)) = (&primary.body, &shadow.body) else {
            return Err("body_too_large");
        };
        if a == b && encoding(primary).eq_ignore_ascii_case(encoding(shadow)) {
            return Ok(Vec::new());
        }
        let a = decode(a, encoding(primary), limit)?;
        let b = decode(b, encoding(shadow), limit)?;
        let mut found = Vec::new();
        if a != b {
            match (serde_json::from_slice(&a), serde_json::from_slice(&b)) {
                (Ok(a), Ok(b)) => self.walk(&a, &b, &mut String::new(), &mut found),
                // The empty pointer names the whole body.
                _ => self.report("", &mut found),
            }
        }
        Ok(found)
    }

    fn walk(&self, a: &Value, b: &Value, path: &mut String, found: &mut Vec<String>) {
        match (a, b) {
            (Value::Object(a), Value::Object(b)) => {
                let added = b.keys().filter(|key| !a.contains_key(*key));
                for key in a.keys().chain(added) {
                    let segment = key.replace('~', "~0").replace('/', "~1");
                    self.child(&segment, a.get(key), b.get(key), path, found);
                }
            }
            (Value::Array(a), Value::Array(b)) => {
                for i in 0..a.len().max(b.len()) {
                    self.child(&i.to_string(), a.get(i), b.get(i), path, found);
                }
            }
            _ if same_scalar(a, b) => {}
            _ => self.report(path, found),
        }
    }

    fn child(
        &self,
        segment: &str,
        a: Option<&Value>,
        b: Option<&Value>,
        path: &mut String,
        found: &mut Vec<String>,
    ) {
        // One extra path is enough to know that the list was cut.
        if found.get(MAX_PATHS).is_some() {
            return;
        }
        let parent = path.len();
        path.push('/');
        path.push_str(segment);
        match (a, b) {
            (Some(a), Some(b)) => self.walk(a, b, path, found),
            _ => self.report(path, found),
        }
        path.truncate(parent);
    }

    fn report(&self, path: &str, found: &mut Vec<String>) {
        if !self.ignore.iter().any(|pattern| covers(pattern, path)) {
            found.push(path.to_owned());
        }
    }
}

fn encoding(reply: &Reply) -> &str {
    reply.encoding.as_deref().unwrap_or("identity").trim()
}

fn same_scalar(a: &Value, b: &Value) -> bool {
    match (a, b) {
        // 1 and 1.0 are the same JSON number. Compare as integers, because
        // converting a large integer to a float would round it.
        (Value::Number(x), Value::Number(y)) if x.is_f64() != y.is_f64() => {
            integer(x) == integer(y)
        }
        _ => a == b,
    }
}

fn integer(number: &serde_json::Number) -> Option<i128> {
    number.as_i128().or_else(|| {
        let float = number.as_f64()?;
        (float.fract() == 0.0).then_some(float as i128)
    })
}

pub(crate) fn decode<'a>(
    body: &'a [u8],
    encoding: &str,
    limit: usize,
) -> Result<Cow<'a, [u8]>, &'static str> {
    // HEAD and empty replies can name an encoding without having a body.
    if body.is_empty() || encoding.eq_ignore_ascii_case("identity") {
        if body.len() > limit {
            return Err("body_too_large");
        }
        return Ok(body.into());
    }
    if !encoding.eq_ignore_ascii_case("gzip") {
        return Err("unsupported_encoding");
    }
    let mut decoded = Vec::new();
    flate2::read::MultiGzDecoder::new(body)
        .take((limit as u64).saturating_add(1))
        .read_to_end(&mut decoded)
        .map_err(|_| "invalid_encoding")?;
    if decoded.len() > limit {
        return Err("body_too_large");
    }
    Ok(decoded.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn reply(status: u16, body: &[u8]) -> Reply {
        Reply {
            status,
            encoding: None,
            body: Some(body.to_vec()),
        }
    }

    fn gzip(body: &[u8], level: u32) -> Reply {
        let mut out = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::new(level));
        out.write_all(body).unwrap();
        Reply {
            encoding: Some("GZIP".into()),
            ..reply(200, &out.finish().unwrap())
        }
    }

    fn rules(ignore: &[&str]) -> Compare {
        Compare {
            ignore: ignore.iter().map(|s| s.to_string()).collect(),
        }
    }

    fn mismatch(paths: &[&str]) -> Outcome {
        Outcome::Mismatch {
            body_match: Some(paths.is_empty()),
            paths: paths.iter().map(|s| s.to_string()).collect(),
            truncated: false,
        }
    }

    fn check(ignore: &[&str], a: &str, b: &str) -> Outcome {
        rules(ignore).compare(
            &reply(200, a.as_bytes()),
            &reply(200, b.as_bytes()),
            1 << 20,
        )
    }

    #[test]
    fn json_is_compared_by_value() {
        for (a, b) in [
            (
                r#"{"a":1,"b":[true,null]}"#,
                r#"{ "b": [true, null], "a": 1.0 }"#,
            ),
            ("plain", "plain"),
            ("", ""),
        ] {
            assert_eq!(check(&[], a, b), Outcome::Match, "{a} {b}");
        }
        for (a, b, paths) in [
            (
                r#"{"a":{"x/y~z":1},"gone":1}"#,
                r#"{"a":{"x/y~z":2},"new":1}"#,
                &["/a/x~1y~0z", "/gone", "/new"][..],
            ),
            ("[1,2]", "[1,3,4]", &["/1", "/2"]),
            ("[2,1]", "[1,2]", &["/0", "/1"]),
            (r#"{"a":1}"#, r#"{"a":"1"}"#, &["/a"]),
            (r#"{"a":1}"#, r#"{"a":1.5}"#, &["/a"]),
            ("9007199254740993", "9007199254740992", &[""]),
            ("9007199254740993", "9007199254740992.0", &[""]),
            ("1.5", "2.5", &[""]),
            ("{}", "[]", &[""]),
            ("{}", "oops", &[""]),
            ("one", "two", &[""]),
        ] {
            assert_eq!(check(&[], a, b), mismatch(paths), "{a} {b}");
        }
    }

    #[test]
    fn ignored_paths_cover_their_subtree_only() {
        let a = r#"{"at":{"s":1},"items":[{"id":1,"ts":1},{"id":2,"ts":2}]}"#;
        let b = r#"{"at":{"s":2},"items":[{"id":1,"ts":3},{"id":9,"ts":4}]}"#;
        assert_eq!(
            check(&["/at", "/items/*/ts"], a, b),
            mismatch(&["/items/1/id"])
        );
        assert_eq!(
            check(&["/at/s/deeper", "/items"], a, b),
            mismatch(&["/at/s"])
        );
        assert_eq!(check(&["/at", "/items"], a, b), Outcome::Match);
        assert_eq!(check(&[""], a, b), Outcome::Match);
        assert_eq!(check(&[""], "one", "two"), Outcome::Match);
        // Sharing a name prefix is not the same path.
        assert_eq!(
            check(&["/a"], r#"{"ab":1}"#, r#"{"ab":2}"#),
            mismatch(&["/ab"])
        );
    }

    #[test]
    fn long_path_lists_are_cut() {
        let list = |n: usize, v: u8| serde_json::to_string(&vec![v; n]).unwrap();
        for (n, cut) in [(MAX_PATHS, false), (MAX_PATHS + 1, true), (100, true)] {
            let Outcome::Mismatch {
                paths, truncated, ..
            } = check(&[], &list(n, 1), &list(n, 2))
            else {
                panic!("expected a mismatch")
            };
            assert_eq!((paths.len(), truncated), (MAX_PATHS, cut));
        }
        // Different and missing items both stop the walk early.
        for other in [list(100, 2), "[]".into()] {
            let a = serde_json::from_str(&list(100, 1)).unwrap();
            let b = serde_json::from_str(&other).unwrap();
            let mut found = Vec::new();
            rules(&[]).walk(&a, &b, &mut String::new(), &mut found);
            assert_eq!(found.len(), MAX_PATHS + 1);
        }
    }

    #[test]
    fn status_differences_survive_an_unreadable_body() {
        let large = |status| Reply {
            body: None,
            ..reply(status, b"")
        };
        let run = |a: &Reply, b: &Reply| rules(&[]).compare(a, b, 100);
        assert_eq!(run(&reply(200, b"x"), &reply(500, b"x")), mismatch(&[]));
        assert_eq!(run(&reply(200, b"x"), &reply(500, b"y")), mismatch(&[""]));
        assert_eq!(
            run(&large(200), &reply(500, b"x")),
            Outcome::Mismatch {
                body_match: None,
                paths: vec![],
                truncated: false
            }
        );
        for (a, b) in [
            (large(200), reply(200, b"")),
            (reply(200, b""), large(200)),
            (large(200), large(200)),
        ] {
            assert_eq!(run(&a, &b), Outcome::Skipped("body_too_large"));
        }
    }

    #[test]
    fn gzip_is_decoded_within_the_limit() {
        let body = br#"{"a":1,"b":"bbbbbbbbbbbbbbbbbbbbbbbb"}"#;
        let run = |a: &Reply, b: &Reply, limit| rules(&[]).compare(a, b, limit);
        assert_eq!(
            run(&gzip(body, 0), &gzip(body, 9), body.len()),
            Outcome::Match
        );
        assert_eq!(
            run(&gzip(body, 9), &reply(200, body), body.len()),
            Outcome::Match
        );
        assert_eq!(
            run(&gzip(br#"{"a":2}"#, 9), &reply(200, br#"{"a":1}"#), 100),
            mismatch(&["/a"])
        );
        assert_eq!(
            run(&gzip(body, 0), &gzip(body, 9), body.len() - 1),
            Outcome::Skipped("body_too_large")
        );
        let named = |encoding: &str, body: &[u8]| Reply {
            encoding: Some(encoding.into()),
            ..reply(200, body)
        };
        assert_eq!(
            run(&named("gzip", b"junk"), &reply(200, b"x"), 100),
            Outcome::Skipped("invalid_encoding")
        );
        assert_eq!(
            run(&named("br", b"one"), &named("br", b"two"), 100),
            Outcome::Skipped("unsupported_encoding")
        );
        for (a, b) in [
            (named("br", b"one"), named("BR", b"one")),
            (named("br", b""), reply(200, b"")),
            (named("identity", b"x"), reply(200, b"x")),
        ] {
            assert_eq!(run(&a, &b, 100), Outcome::Match);
        }
    }
}
