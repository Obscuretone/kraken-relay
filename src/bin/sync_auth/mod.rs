use axum::http::{HeaderMap, HeaderValue, StatusCode, uri::Authority};
use sha2::{Digest, Sha256};
use std::{env, fs};
use subtle::ConstantTimeEq;

const PROXY_KEY: &str = "x-kraken-proxy-key";
const PROXY_SUBJECT: &str = "x-kraken-subject";
const KEY_PROTOCOL: &str = "kraken.auth.";

#[derive(Clone)]
pub(super) enum Auth {
    DevelopmentKey([u8; 32]),
    NtkaProxy {
        proxy_key: [u8; 32],
        owner_subject: HeaderValue,
    },
}

impl Auth {
    pub(super) fn load(origin: &str) -> Result<Self, Box<dyn std::error::Error>> {
        let mode = match env::var("KRAKEN_SYNC_AUTH") {
            Ok(mode) => mode,
            Err(env::VarError::NotPresent) => "key".into(),
            Err(error) => return Err(error.into()),
        };
        let token = fs::read_to_string(
            env::var_os("KRAKEN_SYNC_TOKEN_FILE").ok_or("Set KRAKEN_SYNC_TOKEN_FILE")?,
        )?;
        let owner = env::var("KRAKEN_SYNC_OWNER_SUB").ok();
        Self::configure(&mode, origin, token.trim(), owner.as_deref())
    }

    fn configure(
        mode: &str,
        origin: &str,
        token: &str,
        owner: Option<&str>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        if !valid_token(token) {
            return Err("The token file must contain a 64-digit hexadecimal secret".into());
        }
        let key = Sha256::digest(token.as_bytes()).into();
        match mode {
            "key" => Ok(Self::DevelopmentKey(key)),
            "ntka" => {
                let authority = origin
                    .strip_prefix("https://")
                    .ok_or("ntka requires an HTTPS origin")?;
                if authority.contains('@') || authority.parse::<Authority>().is_err() {
                    return Err(
                        "Configure the exact HTTPS origin without a path or userinfo".into(),
                    );
                }
                let subject = owner
                    .filter(|value| {
                        !value.is_empty()
                            && value.len() <= 255
                            && value
                                .bytes()
                                .all(|byte| byte.is_ascii_graphic() && byte != b',')
                    })
                    .ok_or("Set KRAKEN_SYNC_OWNER_SUB to the owner's immutable ntka subject")?;
                Ok(Self::NtkaProxy {
                    proxy_key: key,
                    owner_subject: HeaderValue::from_str(subject)?,
                })
            }
            _ => Err("KRAKEN_SYNC_AUTH must be 'key' or 'ntka'".into()),
        }
    }

    pub(super) fn uses_ntka(&self) -> bool {
        matches!(self, Self::NtkaProxy { .. })
    }

    pub(super) fn authorize_page(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        let Self::NtkaProxy {
            proxy_key,
            owner_subject,
        } = self
        else {
            return Ok(());
        };
        let key = single_header(headers, PROXY_KEY).and_then(|value| value.to_str().ok());
        if !key.is_some_and(|key| key_matches(proxy_key, key)) {
            return Err(StatusCode::UNAUTHORIZED);
        }
        if single_header(headers, PROXY_SUBJECT) != Some(owner_subject) {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(())
    }

    pub(super) fn authorize_socket(
        &self,
        headers: &HeaderMap,
        protocols: &[&str],
    ) -> Result<(), StatusCode> {
        let Self::DevelopmentKey(expected) = self else {
            return self.authorize_page(headers);
        };
        let mut keys = protocols
            .iter()
            .filter_map(|protocol| protocol.strip_prefix(KEY_PROTOCOL));
        if !keys.next().is_some_and(|key| key_matches(expected, key)) || keys.next().is_some() {
            return Err(StatusCode::UNAUTHORIZED);
        }
        Ok(())
    }
}

pub(super) fn single_header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a HeaderValue> {
    let mut values = headers.get_all(name).iter();
    let first = values.next()?;
    values.next().is_none().then_some(first)
}

fn valid_token(token: &str) -> bool {
    token.len() == 64 && token.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn key_matches(expected: &[u8; 32], key: &str) -> bool {
    valid_token(key) && bool::from(expected.ct_eq(Sha256::digest(key.as_bytes()).as_slice()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const ORIGIN: &str = "https://kraken.example.test";

    #[test]
    fn ntka_requires_an_exact_owner_and_proxy_key() {
        let auth = Auth::configure("ntka", ORIGIN, KEY, Some("owner-id")).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(PROXY_SUBJECT, HeaderValue::from_static("owner-id"));
        let development_protocol = format!("{KEY_PROTOCOL}{KEY}");
        assert_eq!(
            auth.authorize_socket(&headers, &["kraken.v1", &development_protocol]),
            Err(StatusCode::UNAUTHORIZED)
        );

        headers.insert(PROXY_KEY, HeaderValue::from_static(KEY));
        assert_eq!(auth.authorize_socket(&headers, &["kraken.v1"]), Ok(()));
        headers.append(PROXY_SUBJECT, HeaderValue::from_static("owner-id"));
        assert_eq!(auth.authorize_page(&headers), Err(StatusCode::FORBIDDEN));
        headers.insert(
            PROXY_SUBJECT,
            HeaderValue::from_static("owner@example.test"),
        );
        assert_eq!(auth.authorize_page(&headers), Err(StatusCode::FORBIDDEN));
        headers.append(PROXY_KEY, HeaderValue::from_static(KEY));
        assert_eq!(auth.authorize_page(&headers), Err(StatusCode::UNAUTHORIZED));
    }

    #[test]
    fn ntka_configuration_fails_closed() {
        assert!(Auth::configure("ntka", "http://127.0.0.1:8789", KEY, Some("owner")).is_err());
        assert!(
            Auth::configure(
                "ntka",
                "https://kraken.example.test/",
                KEY,
                Some("owner")
            )
            .is_err()
        );
        assert!(Auth::configure("ntka", ORIGIN, KEY, None).is_err());
        assert!(Auth::configure("ntka", ORIGIN, KEY, Some("guest, owner")).is_err());
        assert!(Auth::configure("unexpected", ORIGIN, KEY, Some("owner")).is_err());
    }
}
