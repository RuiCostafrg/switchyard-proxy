use serde::Deserialize;

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub b_percent: u8,
    pub shadow: bool,
    pub capture: bool,
    pub recording: Filter,
    pub access: Filter,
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
            return Err("invalid path or percentage".into());
        }
        // Keep small tables and early hits on the linear path. Prefixes in
        // the tail require the original order across different paths.
        const LINEAR: usize = 16;
        let mut linear_len = rules.len();
        if let Some(tail) = rules.get_mut(LINEAR..)
            && !tail.iter().any(|r| r.prefix)
        {
            // Stable ordering preserves precedence across methods and duplicates.
            tail.sort_by(|a, b| a.path.cmp(&b.path));
            linear_len = LINEAR;
        }
        Ok(Self {
            default,
            rules,
            linear_len,
        })
    }

    pub fn select(&self, method: &str, path: &str) -> (&str, &Policy) {
        let (head, tail) = self.rules.split_at(self.linear_len);
        for rule in head {
            if rule.method.as_deref().is_none_or(|m| m == method)
                && (path == rule.path
                    || (rule.prefix
                        && path
                            .strip_prefix(&rule.path)
                            .is_some_and(|s| s.starts_with('/'))))
            {
                return (&rule.path, &rule.policy);
            }
        }
        let start = tail.partition_point(|r| r.path.as_str() < path);
        for rule in &tail[start..] {
            if rule.path != path {
                break;
            }
            if rule.method.as_deref().is_none_or(|m| m == method) {
                return (&rule.path, &rule.policy);
            }
        }
        ("default", &self.default)
    }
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

        for prefix in [false, true] {
            rules[20]["prefix"] = json!(prefix);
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
