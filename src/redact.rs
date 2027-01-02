//! Replace personal values in a fixture before it is stored.
use crate::{compare::decode, replay::MAX_BODY};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use std::{collections::hash_map::RandomState, hash::BuildHasher};

/// Replaces the values of the named JSON keys, query parameters and form fields.
///
/// Equal values get equal tokens, so a value that travels from the client to an
/// upstream still matches on replay. The key is random and never stored.
pub struct Redactor {
    names: Vec<String>,
    key: RandomState,
}

impl Redactor {
    pub fn new(names: impl IntoIterator<Item = String>) -> Self {
        Self {
            names: names.into_iter().map(|n| n.to_lowercase()).collect(),
            key: RandomState::new(),
        }
    }

    /// Fails when a body cannot be read, so nothing unchecked is stored.
    pub fn fixture(&self, fixture: &mut Value) -> Result<(), String> {
        if self.names.is_empty() {
            return Ok(());
        }
        if let Some(target) = fixture["target"].as_str()
            && let Some((path, query)) = target.split_once('?')
        {
            fixture["target"] = format!("{path}?{}", self.pairs(query)).into();
        }
        for side in ["request", "response"] {
            self.body(fixture, side)
                .map_err(|e| format!("cannot redact the {side} body: {e}"))?;
        }
        Ok(())
    }

    fn body(&self, fixture: &mut Value, side: &str) -> Result<(), String> {
        let [data, kind, encoding] = ["base64", "type", "encoding"].map(|s| format!("{side}_{s}"));
        let Some(raw) = fixture[&data].as_str() else {
            return Ok(());
        };
        let raw = STANDARD.decode(raw).map_err(|e| e.to_string())?;
        if raw.is_empty() {
            return Ok(());
        }
        let coding = fixture[&encoding].as_str().unwrap_or("identity").trim();
        let plain = decode(&raw, coding, MAX_BODY)?;
        let form = fixture[&kind]
            .as_str()
            .is_some_and(|t| crate::replay::media_type(t) == "application/x-www-form-urlencoded");
        let cleaned = if form {
            let text = std::str::from_utf8(&plain).map_err(|e| e.to_string())?;
            let cleaned = self.pairs(text);
            if cleaned == text {
                return Ok(());
            }
            cleaned.into_bytes()
        } else {
            let original: Value =
                serde_json::from_slice(&plain).map_err(|_| "not JSON or a form".to_owned())?;
            let mut value = original.clone();
            self.walk(&mut value);
            if value == original {
                return Ok(());
            }
            value.to_string().into_bytes()
        };
        fixture[&data] = STANDARD.encode(cleaned).into();
        fixture[&encoding] = Value::Null;
        Ok(())
    }

    fn named(&self, name: &str) -> bool {
        self.names.contains(&name.to_lowercase())
    }

    fn walk(&self, value: &mut Value) {
        match value {
            Value::Object(map) => {
                for (key, child) in map {
                    if self.named(key) {
                        self.replace(child);
                    } else {
                        self.walk(child);
                    }
                }
            }
            Value::Array(items) => items.iter_mut().for_each(|item| self.walk(item)),
            _ => {}
        }
    }

    /// Keeps the JSON type, so the service can still parse the value.
    fn replace(&self, value: &mut Value) {
        match value {
            Value::String(text) => *text = self.token(text),
            Value::Number(number) => {
                // 1 and 1.0 are the same JSON number.
                let text = number.to_string();
                let text = text.strip_suffix(".0").unwrap_or(&text);
                *value = self.number(text).into();
            }
            Value::Object(map) => map.values_mut().for_each(|child| self.replace(child)),
            Value::Array(items) => items.iter_mut().for_each(|item| self.replace(item)),
            Value::Null | Value::Bool(_) => {}
        }
    }

    fn token(&self, text: &str) -> String {
        if text.is_empty() {
            String::new()
        } else if text.bytes().all(|b| b.is_ascii_digit()) {
            self.number(text).to_string()
        } else {
            format!("redacted-{:016x}", self.key.hash_one(text))
        }
    }

    fn number(&self, text: &str) -> u64 {
        100_000_000 + self.key.hash_one(text) % 900_000_000
    }

    fn pairs(&self, query: &str) -> String {
        let clean = |pair: &str| {
            let (name, value) = crate::replay::pairs(pair).pop()?;
            let raw_name = pair.split('=').next()?;
            self.named(&name)
                .then(|| format!("{raw_name}={}", self.token(&value)))
        };
        query
            .split('&')
            .map(|pair| clean(pair).unwrap_or_else(|| pair.to_owned()))
            .collect::<Vec<_>>()
            .join("&")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fixture(target: &str, kind: &str, request: &[u8], response: &[u8]) -> Value {
        json!({
            "target": target,
            "request_type": kind,
            "request_base64": STANDARD.encode(request),
            "response_base64": STANDARD.encode(response),
        })
    }

    fn body(fixture: &Value, side: &str) -> Vec<u8> {
        STANDARD
            .decode(fixture[format!("{side}_base64")].as_str().unwrap())
            .unwrap()
    }

    fn redactor() -> Redactor {
        Redactor::new(["Email".to_owned(), "phone".to_owned()])
    }

    #[test]
    fn equal_values_share_a_token_across_query_form_and_json() {
        let mut f = fixture(
            "/u?EMAIL=a%40b.c&q=a%2Fb&phone=123",
            "application/x-www-form-urlencoded; charset=utf-8",
            b"email=a%40b.c&keep=1",
            br#"{"list":[{"email":"a@b.c","phone":123}],"phone":"123","price":5}"#,
        );
        redactor().fixture(&mut f).unwrap();
        let response: Value = serde_json::from_slice(&body(&f, "response")).unwrap();
        let email = response["list"][0]["email"].as_str().unwrap();
        let phone = response["list"][0]["phone"].as_u64().unwrap();
        assert!(email.starts_with("redacted-") && email.len() == 25);
        assert!((100_000_000..1_000_000_000).contains(&phone));
        assert_eq!(response["phone"], phone.to_string());
        assert_eq!(response["price"], 5);
        assert_eq!(
            f["target"],
            format!("/u?EMAIL={email}&q=a%2Fb&phone={phone}")
        );
        assert_eq!(
            body(&f, "request"),
            format!("email={email}&keep=1").into_bytes()
        );
    }

    #[test]
    fn different_values_and_recorders_get_different_tokens() {
        let (one, two) = (redactor(), redactor());
        assert_ne!(one.token("a"), one.token("b"));
        assert_ne!(one.token("a"), two.token("a"));
        assert_ne!(one.number("1"), one.number("2"));
        let mut same = json!({"phone": [1, 1.0, 1.5]});
        one.walk(&mut same);
        assert_eq!(same["phone"][0], same["phone"][1]);
        assert_ne!(same["phone"][0], same["phone"][2]);
    }

    #[test]
    fn nested_values_keep_their_shape() {
        let mut value = json!({"email": {"a": ["x", true, null, ""], "b": 1.5}});
        redactor().walk(&mut value);
        let inner = &value["email"];
        assert!(inner["a"][0].as_str().unwrap().starts_with("redacted-"));
        assert_eq!(inner["a"][1], true);
        assert_eq!(inner["a"][2], Value::Null);
        assert_eq!(inner["a"][3], "");
        assert!(inner["b"].as_u64().unwrap() >= 100_000_000);
    }

    #[test]
    fn untouched_json_keeps_its_bytes_and_unreadable_bodies_are_refused() {
        let mut f = fixture("/", "application/json", b"", b"{ \"b\": 1, \"a\": 2 }");
        redactor().fixture(&mut f).unwrap();
        assert_eq!(body(&f, "response"), b"{ \"b\": 1, \"a\": 2 }");

        let mut html = fixture("/", "text/html", b"", b"<p>a@b.c</p>");
        let error = redactor().fixture(&mut html).unwrap_err();
        assert!(error.contains("response body"), "{error}");
        // Without names there is nothing to clean.
        Redactor::new([]).fixture(&mut html).unwrap();
        // Recordings without bodies have nothing to clean either.
        redactor().fixture(&mut json!({"target": "/"})).unwrap();
    }

    #[test]
    fn gzip_bodies_are_stored_decoded() {
        use std::io::Write;
        let mut out = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        out.write_all(br#"{"email":"a@b.c"}"#).unwrap();
        let mut f = fixture("/", "application/json", b"", &out.finish().unwrap());
        f["response_encoding"] = "gzip".into();
        let form = "application/x-www-form-urlencoded";
        let mut untouched = fixture("/", form, b"", b"");
        untouched["request_base64"] = f["response_base64"].clone();
        untouched["request_encoding"] = "gzip".into();
        let before = untouched.clone();
        redactor().fixture(&mut untouched).unwrap();
        assert_eq!(untouched, before);
        redactor().fixture(&mut f).unwrap();
        assert_eq!(f["response_encoding"], Value::Null);
        assert!(body(&f, "response").starts_with(br#"{"email":"redacted-"#));
    }
}
