use serde::Deserialize;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub b_percent: u8,
    pub shadow: bool,
    pub capture: bool,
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
}

impl Routes {
    pub fn parse(default: &str, rules: &str) -> Result<Self, String> {
        let default: Policy = serde_json::from_str(default).map_err(|e| e.to_string())?;
        let rules: Vec<Rule> = serde_json::from_str(rules).map_err(|e| e.to_string())?;
        if default.b_percent > 100
            || rules.iter().any(|r| {
                r.policy.b_percent > 100
                    || !r.path.starts_with('/')
                    || r.path.contains(['?', '#'])
                    || (r.prefix && r.path.ends_with('/'))
            })
        {
            return Err("invalid path or percentage".into());
        }
        Ok(Self { default, rules })
    }

    pub fn select(&self, method: &str, path: &str) -> (&str, &Policy) {
        for rule in &self.rules {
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
