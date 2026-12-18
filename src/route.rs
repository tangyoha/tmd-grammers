//! Secrets enter via the first private stdin frame only. A missing proxy
//! field and an explicit null have deliberately different meanings.
use crate::Result;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde::{Deserialize, Deserializer};
use std::net::IpAddr;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Proxy {
    scheme: String,
    hostname: String,
    port: u16,
    username: Option<String>,
    password: Option<String>,
}

impl Proxy {
    pub(crate) fn url(self) -> Result<String> {
        let host = match self.hostname.parse::<IpAddr>() {
            Ok(IpAddr::V6(ip)) => format!("[{ip}]"),
            Ok(IpAddr::V4(ip)) => ip.to_string(),
            Err(_)
                if self.hostname.len() <= 253
                    && self.hostname.rsplit('.').next().is_some_and(|s| {
                        s.bytes().any(|b| b.is_ascii_alphabetic())
                            && !s.to_ascii_lowercase().starts_with("0x")
                    })
                    && self.hostname.split('.').all(|part| {
                        (1..=63).contains(&part.len())
                            && !part.starts_with('-')
                            && !part.ends_with('-')
                            && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
                    }) =>
            {
                self.hostname
            }
            _ => return Err("invalid_proxy"),
        };
        let user = self.username.unwrap_or_default();
        let pass = self.password.unwrap_or_default();
        if self.port == 0
            || !matches!(self.scheme.as_str(), "http" | "socks4" | "socks5")
            || [&user, &pass]
                .iter()
                .any(|s| s.len() > 255 || s.chars().any(char::is_control))
            || user.is_empty() && !pass.is_empty()
            || self.scheme == "socks4" && !pass.is_empty()
            || self.scheme == "socks5" && user.is_empty() != pass.is_empty()
            || self.scheme == "http" && user.contains(':')
        {
            return Err("invalid_proxy");
        }
        let auth = if user.is_empty() {
            String::new()
        } else {
            format!(
                "{}:{}@",
                utf8_percent_encode(&user, NON_ALPHANUMERIC),
                utf8_percent_encode(&pass, NON_ALPHANUMERIC)
            )
        };
        Ok(format!("{}://{auth}{host}:{}", self.scheme, self.port))
    }
}

#[derive(Default)]
pub(crate) enum Route {
    #[default]
    Missing,
    Via(Option<Proxy>),
}
impl<'de> Deserialize<'de> for Route {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Option::<Proxy>::deserialize(d).map(Self::Via)
    }
}
impl Route {
    pub(crate) fn resolve(self, legacy: Option<String>) -> Result<Option<String>> {
        match (self, legacy) {
            (Self::Missing, Some(endpoint)) => Ok(Some(endpoint)),
            (Self::Via(proxy), None) => proxy.map(Proxy::url).transpose(),
            _ => Err("invalid_proxy"),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn missing_cannot_enable_direct_or_override_explicit_proxy() {
        assert!(Route::Missing.resolve(None).is_err());
        assert_eq!(
            serde_json::from_str::<Route>("null")
                .unwrap()
                .resolve(None)
                .unwrap(),
            None
        );
        assert!(Route::Via(None).resolve(Some("saved".into())).is_err());
        let mut route =
            json!({"scheme":"http","hostname":"::1","port":80,"username":"@","password":"%20/"});
        let parse = |r| serde_json::from_value::<Route>(r).unwrap().resolve(None);
        assert_eq!(
            parse(route.clone()).unwrap().unwrap(),
            "http://%40:%2520%2F@[::1]:80"
        );
        for (key, val) in [
            ("scheme", "socks4"),
            ("hostname", "a@b"),
            ("password", "a\nb"),
            ("scheme", "ftp"),
        ] {
            let mut invalid = route.clone();
            invalid[key] = json!(val);
            assert!(parse(invalid).is_err());
        }
        route["port"] = json!(0);
        assert!(parse(route).is_err());
    }
}
