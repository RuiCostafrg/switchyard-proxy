pub mod compare;
pub mod redact;
pub mod replay;
use compare::Compare;
use serde::Deserialize;
use std::sync::Arc;

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub b_percent: u8,
    pub shadow: bool,
    pub capture: bool,
    pub recording: Filter,
    pub access: Filter,
    /// Compare shadow responses with the primary. Requires `shadow`.
    pub compare: Option<Arc<Compare>>,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Filter {
    failures_only: bool,
    percent: Option<u8>,
}

impl Filter {
    pub fn allows(self, status: u16, bucket: u8) -> bool {
        (!self.failures_only || status >= 400) && bucket < self.percent.unwrap_or(100)
    }
}

impl Policy {
    fn invalid(&self) -> bool {
        [
            Some(self.b_percent),
            self.recording.percent,
            self.access.percent,
        ]
        .into_iter()
        .flatten()
        .any(|n| n > 100)
            || self
                .compare
                .as_ref()
                .is_some_and(|c| !self.shadow || c.invalid())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Rule {
    path: String,
    #[serde(default)]
    prefix: bool,
    method: Option<String>,
    policy: Policy,
}

pub struct Routes {
    default: Policy,
    rules: Vec<Rule>,
    linear_len: usize,
    linear_gaps: Vec<std::ops::Range<usize>>,
}

impl Routes {
    pub fn parse(default: &str, rules: &str) -> Result<Self, String> {
        let default: Policy = serde_json::from_str(default).map_err(|e| e.to_string())?;
        let mut rules: Vec<Rule> = serde_json::from_str(rules).map_err(|e| e.to_string())?;
        if default.invalid()
            || rules.iter().any(|r| {
                r.policy.invalid()
                    || !r.path.starts_with('/')
                    || r.path.contains(['?', '#'])
                    || (r.prefix && r.path.ends_with('/'))
            })
        {
            return Err("invalid path, percentage or compare settings".into());
        }
        // Keep early hits linear. Never reorder across a prefix, and only
        // index long runs in mixed tables to avoid many small searches.
        const LINEAR: usize = 16;
        const MIN_RUN: usize = 64;
        let mut linear_len = rules.len();
        let mut linear_gaps = Vec::new();
        let mut previous_end = None;
        let mut start = LINEAR;
        let total = rules.len();
        for run in rules
            .get_mut(LINEAR..)
            .unwrap_or_default()
            .split_mut(|r| r.prefix)
        {
            let end = start + run.len();
            if run.len() >= MIN_RUN || (start == LINEAR && end == total) {
                // Stable sorting preserves method and duplicate precedence.
                run.sort_by(|a, b| a.path.cmp(&b.path));
                if let Some(prev) = previous_end {
                    linear_gaps.push(prev..start);
                } else {
                    linear_len = start;
                }
                previous_end = Some(end);
            }
            start = end + 1;
        }
        if let Some(end) = previous_end
            && end < total
        {
            linear_gaps.push(end..total);
        }
        Ok(Self {
            default,
            rules,
            linear_len,
            linear_gaps,
        })
    }

    pub fn select(&self, method: &str, path: &str) -> (&str, &Policy) {
        let (head, tail) = self.rules.split_at(self.linear_len);
        if let Some(rule) = linear_match(head, method, path) {
            return (&rule.path, &rule.policy);
        }
        if self.linear_gaps.is_empty() {
            return exact_match(tail, method, path)
                .map_or(("default", &self.default), |r| (&r.path, &r.policy));
        }
        self.select_mixed(method, path)
    }

    #[inline(never)]
    fn select_mixed(&self, method: &str, path: &str) -> (&str, &Policy) {
        let mut next = self.linear_len;
        for gap in &self.linear_gaps {
            if let Some(rule) = exact_match(&self.rules[next..gap.start], method, path)
                .or_else(|| linear_match(&self.rules[gap.clone()], method, path))
            {
                return (&rule.path, &rule.policy);
            }
            next = gap.end;
        }
        exact_match(&self.rules[next..], method, path)
            .map_or(("default", &self.default), |r| (&r.path, &r.policy))
    }
}

fn exact_match<'a>(tail: &'a [Rule], method: &str, path: &str) -> Option<&'a Rule> {
    let start = tail.partition_point(|r| r.path.as_str() < path);
    for rule in &tail[start..] {
        if rule.path != path {
            break;
        }
        if rule.method.as_deref().is_none_or(|m| m == method) {
            return Some(rule);
        }
    }
    None
}

fn linear_match<'a>(head: &'a [Rule], method: &str, path: &str) -> Option<&'a Rule> {
    head.iter().find(|rule| {
        rule.method.as_deref().is_none_or(|m| m == method)
            && (path == rule.path
                || (rule.prefix
                    && path
                        .strip_prefix(&rule.path)
                        .is_some_and(|s| s.starts_with('/'))))
    })
}

impl Policy {
    pub fn use_b(&self, bucket: u8) -> bool {
        bucket < self.b_percent
    }

    pub fn mirror(&self, method: &str, writes: bool) -> bool {
        self.shadow && (writes || matches!(method, "GET" | "HEAD" | "OPTIONS"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn boundaries() {
        for n in [0, 1, 50, 99, 100] {
            let p = Policy {
                b_percent: n,
                ..Default::default()
            };
            assert_eq!((0..100).filter(|&i| p.use_b(i)).count(), n as usize);
        }
        for d in [r#"{"b_percent":101}"#, r#"{"typo":1}"#, "bad"] {
            assert!(Routes::parse(d, "[]").is_err());
        }
        for (path, prefix, n) in [
            ("x", false, 0),
            ("/x", false, 101),
            ("/x?", false, 0),
            ("/x#", false, 0),
            ("/x/", true, 0),
        ] {
            let rule = serde_json::json!([{"path":path,"prefix":prefix,"policy":{"b_percent":n}}]);
            assert!(Routes::parse("{}", &rule.to_string()).is_err());
        }
    }

    #[test]
    fn compare_needs_shadow_and_json_pointers() {
        for (policy, valid) in [
            (r#"{"shadow":true,"compare":{}}"#, true),
            (r#"{"shadow":true,"compare":{"ignore":["/a/*/b"]}}"#, true),
            (r#"{"shadow":true,"compare":{"ignore":["/a","b"]}}"#, false),
            (
                r#"{"shadow":true,"compare":{"ignore":["","/a~0b~1c"]}}"#,
                true,
            ),
            (r#"{"shadow":true,"compare":{"ignore":["/a~2"]}}"#, false),
            (r#"{"shadow":true,"compare":{"ignore":["/a~0b~"]}}"#, false),
            (r#"{"shadow":true,"compare":{"typo":[]}}"#, false),
            (r#"{"compare":{}}"#, false),
        ] {
            assert_eq!(Routes::parse(policy, "[]").is_ok(), valid, "{policy}");
        }
    }

    #[test]
    fn large_tables_match_an_ordered_scan() {
        use serde_json::json;
        let mut rules: Vec<_> = (0..40)
            .rev()
            .map(|i| {
                json!({
                    "path": format!("/item/{i}"), "policy": {"b_percent": i}
                })
            })
            .collect();
        rules[0] = json!({"path":"/early","prefix":true,"policy":{"b_percent":40}});
        rules.push(json!({"path":"/early/sub","policy":{"b_percent":41}}));
        rules.push(json!({"path":"/x","method":"POST","policy":{"b_percent":42}}));
        rules.push(json!({"path":"/x","policy":{"b_percent":43}}));
        rules.push(json!({"path":"/x","method":"GET","policy":{"b_percent":44}}));
        rules.push(json!({"path":"/z","method":"GET","policy":{"b_percent":45}}));

        // Long exact runs on both sides of a method-specific prefix.
        // Include overlaps that must be resolved on different sides of it.
        rules.extend(
            (0..64)
                .rev()
                .map(|i| json!({"path":format!("/a/{i}"),"policy":{}})),
        );
        let boundary = rules.len();
        rules.push(json!({"path":"/a","method":"GET","policy":{"b_percent":46}}));
        rules.push(json!({"path":"/a/sub","policy":{"b_percent":47}}));
        rules.extend(
            (0..64)
                .rev()
                .map(|i| json!({"path":format!("/b/{i}"),"policy":{}})),
        );
        rules.push(json!({"path":"/x","policy":{"b_percent":48}}));

        for prefix in [false, true] {
            rules[20]["prefix"] = json!(prefix);
            rules[boundary]["prefix"] = json!(prefix);
            let input = serde_json::to_string(&rules).unwrap();
            let ordered: Vec<Rule> = serde_json::from_str(&input).unwrap();
            let routes = Routes::parse(r#"{"b_percent":99}"#, &input).unwrap();
            for method in ["GET", "POST", "get"] {
                for rule in &ordered {
                    for suffix in ["", "/", "/sub", "0"] {
                        let path = format!("{}{suffix}", rule.path);
                        let expected = ordered
                            .iter()
                            .find(|r| {
                                r.method.as_deref().is_none_or(|m| m == method)
                                    && (path == r.path
                                        || (r.prefix && path.starts_with(&format!("{}/", r.path))))
                            })
                            .map_or(("default", 99), |r| (r.path.as_str(), r.policy.b_percent));
                        let (label, policy) = routes.select(method, &path);
                        assert_eq!((label, policy.b_percent), expected, "{method} {path}");
                    }
                }
            }
        }
    }

    #[test]
    fn mixed_index_boundaries() {
        use serde_json::json;
        let mut rules: Vec<_> = (0..146)
            .map(|i| json!({"path":format!("/item/{i}"), "policy":{}}))
            .collect();
        for i in [79, 144, 145] {
            rules[i]["prefix"] = json!(true);
        }
        let parse =
            |rules: &[_]| Routes::parse("{}", &serde_json::to_string(rules).unwrap()).unwrap();
        // 63 exact rules stay linear, 64 get indexed. Adjacent prefixes
        // after the index must still match their descendants.
        let routes = parse(&rules);
        assert_eq!(routes.linear_len, 80);
        assert_eq!(routes.linear_gaps.len(), 1);
        assert_eq!(routes.linear_gaps[0], 144..146);
        assert_eq!(routes.select("GET", "/item/145/sub").0, "/item/145");
        assert!(parse(&rules[..144]).linear_gaps.is_empty());
        assert_eq!(parse(&rules[..79]).linear_len, 16);
        assert_eq!(parse(&rules[..81]).linear_len, 81);
    }

    #[test]
    fn precedence() {
        let routes = Routes::parse(
            r#"{"b_percent":100}"#,
            r#"[
            {"path":"/x","method":"POST","policy":{"capture":true}},
            {"path":"/x","prefix":true,"policy":{"shadow":true,"b_percent":100}},
            {"path":"/y/","policy":{}}
        ]"#,
        )
        .unwrap();
        assert!(routes.select("POST", "/x").1.capture);
        for path in ["/x", "/x/1"] {
            let (label, p) = routes.select("GET", path);
            assert_eq!(label, "/x");
            for method in ["GET", "HEAD", "OPTIONS"] {
                assert!(p.mirror(method, false));
            }
            assert!(!p.mirror("POST", false));
            assert!(p.mirror("POST", true));
        }
        for path in ["/xy", "/y/z", "/z"] {
            let (label, p) = routes.select("GET", path);
            assert_eq!(label, "default");
            assert!(p.use_b(99));
            assert!(!p.mirror("GET", true));
        }
        assert!(!routes.select("GET", "/y/").1.use_b(0));
    }
}

#[test]
fn sampling() {
    for percent in [0, 1, 50, 100] {
        for failures_only in [true, false] {
            let filter = Filter {
                percent: Some(percent),
                failures_only,
            };
            for status in [200, 399, 400, 503] {
                let count = (0..100).filter(|&b| filter.allows(status, b)).count();
                assert_eq!(
                    count,
                    if failures_only && status < 400 {
                        0
                    } else {
                        percent as usize
                    }
                );
            }
        }
    }
    assert!(Filter::default().allows(200, 99));
    for field in ["recording", "access"] {
        for n in [100, 101] {
            let d = serde_json::json!({field:{"percent":n}});
            assert_eq!(Routes::parse(&d.to_string(), "[]").is_ok(), n == 100);
        }
    }
}
