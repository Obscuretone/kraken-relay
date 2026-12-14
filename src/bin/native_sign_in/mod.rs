use super::{App, no_store};
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tokio::sync::Mutex;
use uuid::Uuid;

const TICKET_NAMES: [&str; 2] = ["__Host-kraken_owner_ticket", "__Host-kraken_ntka"];
const LIFETIME: Duration = Duration::from_secs(45);
const MAX_GRANTS: usize = 32;
type Grants = Arc<Mutex<HashMap<Uuid, Grant>>>;

#[derive(Clone, Default)]
pub(super) struct NativeSignIn(Grants);

struct Grant {
    challenge: String,
    cookie: HeaderValue,
    expires: Instant,
}

impl NativeSignIn {
    async fn issue(&self, challenge: String, cookie: HeaderValue) -> Option<Uuid> {
        let mut grants = self.0.lock().await;
        let now = Instant::now();
        grants.retain(|_, grant| grant.expires > now);
        if grants.len() >= MAX_GRANTS {
            return None;
        }
        let code = Uuid::new_v4();
        grants.insert(
            code,
            Grant {
                challenge,
                cookie,
                expires: now + LIFETIME,
            },
        );
        Some(code)
    }

    async fn redeem(&self, code: Uuid, verifier: &str) -> Option<HeaderValue> {
        if !valid_part(verifier) {
            return None;
        }
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let mut grants = self.0.lock().await;
        let grant = grants.get(&code)?;
        if grant.expires <= Instant::now()
            || !bool::from(grant.challenge.as_bytes().ct_eq(challenge.as_bytes()))
        {
            return None;
        }
        grants.remove(&code).map(|grant| grant.cookie)
    }
}

fn valid_part(value: &str) -> bool {
    value.len() == 43
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn parameters(raw: Option<String>) -> Option<(String, String)> {
    let raw = raw?;
    if raw.len() > 180 {
        return None;
    }
    let pairs: Vec<_> = url::form_urlencoded::parse(raw.as_bytes()).collect();
    let [state, challenge] = pairs.as_slice() else {
        return None;
    };
    if state.0 != "state"
        || challenge.0 != "challenge"
        || !valid_part(&state.1)
        || !valid_part(&challenge.1)
    {
        return None;
    }
    Some((state.1.to_string(), challenge.1.to_string()))
}

fn ticket(headers: &HeaderMap) -> Option<HeaderValue> {
    // Prefer the replacement ticket from the authenticated edge, when renewal occurred.
    let refreshed = super::single_header(headers, "x-kraken-native-renewed-ticket")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next());
    let original = super::single_header(headers, header::COOKIE.as_str())
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let mut cookies = original
        .split(';')
        .map(str::trim)
        .filter(|pair| is_ticket(pair));
    let value = match refreshed.filter(|pair| is_ticket(pair)) {
        Some(value) => value,
        None => {
            let value = cookies.next()?;
            if cookies.next().is_some() {
                return None;
            }
            value
        }
    };
    HeaderValue::from_str(&format!("{value}; Path=/; Secure; HttpOnly; SameSite=Lax")).ok()
}

fn is_ticket(pair: &str) -> bool {
    // OAuth2 Proxy separates the signed payload, timestamp, and signature with `|`.
    pair.split_once('=').is_some_and(|(name, value)| {
        TICKET_NAMES.contains(&name)
            && !value.is_empty()
            && value.len() <= 2048
            && value.bytes().all(|c| {
                c.is_ascii_alphanumeric()
                    || matches!(c, b'_' | b'-' | b'.' | b'=' | b'+' | b'/' | b'%' | b'|')
            })
    })
}

fn owner(app: &App, headers: &HeaderMap) -> Result<(), StatusCode> {
    if !app.auth.uses_ntka() {
        return Err(StatusCode::NOT_FOUND);
    }
    app.auth.authorize_page(headers)
}

pub(super) async fn consent(
    State(app): State<App>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
) -> Response {
    if let Err(status) = owner(&app, &headers) {
        return no_store(status);
    }
    if parameters(raw).is_none() {
        return no_store(StatusCode::BAD_REQUEST);
    }
    (
        [(header::CACHE_CONTROL, "no-store"), (header::REFERRER_POLICY, "no-referrer")],
        Html(r#"<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Connect Kraken for iPhone</title><main><h1>Connect Kraken for iPhone</h1><p>Continue if you just opened Kraken on this device and chose Sign in with ntka.</p><form method="post"><button type="submit">Connect this iPhone</button></form></main></html>"#),
    ).into_response()
}

pub(super) async fn authorize(
    State(app): State<App>,
    RawQuery(raw): RawQuery,
    headers: HeaderMap,
) -> Response {
    if let Err(status) = owner(&app, &headers) {
        return no_store(status);
    }
    if super::single_header(&headers, header::ORIGIN.as_str()) != Some(&app.origin) {
        return no_store(StatusCode::FORBIDDEN);
    }
    let Some((state, challenge)) = parameters(raw) else {
        return no_store(StatusCode::BAD_REQUEST);
    };
    let Some(cookie) = ticket(&headers) else {
        return no_store(StatusCode::UNAUTHORIZED);
    };
    let Some(code) = app.native_sign_in.issue(challenge, cookie).await else {
        return no_store(StatusCode::TOO_MANY_REQUESTS);
    };
    (
        StatusCode::SEE_OTHER,
        [
            (
                header::LOCATION,
                format!("kraken-ios://sign-in?code={code}&state={state}"),
            ),
            (header::CACHE_CONTROL, "no-store".into()),
            (header::REFERRER_POLICY, "no-referrer".into()),
        ],
    )
        .into_response()
}

pub(super) async fn exchange(State(app): State<App>, headers: HeaderMap) -> Response {
    if !app.auth.uses_ntka() {
        return no_store(StatusCode::NOT_FOUND);
    }
    let read = |name| super::single_header(&headers, name).and_then(|value| value.to_str().ok());
    let Some(code) = read("x-kraken-native-code").and_then(|code| Uuid::parse_str(code).ok())
    else {
        return no_store(StatusCode::BAD_REQUEST);
    };
    let Some(verifier) = read("x-kraken-native-verifier") else {
        return no_store(StatusCode::BAD_REQUEST);
    };
    let Some(cookie) = app.native_sign_in.redeem(code, verifier).await else {
        return no_store(StatusCode::UNAUTHORIZED);
    };
    (
        StatusCode::NO_CONTENT,
        [
            (header::SET_COOKIE, cookie),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-store")),
        ],
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn code_is_proof_bound_expiring_and_single_use() {
        let sign_in = NativeSignIn::default();
        let verifier = "a".repeat(43);
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        let cookie = HeaderValue::from_static("__Host-kraken_ntka=test");
        let code = sign_in
            .issue(challenge.clone(), cookie.clone())
            .await
            .unwrap();
        assert!(sign_in.redeem(code, &"b".repeat(43)).await.is_none());
        assert_eq!(sign_in.redeem(code, &verifier).await, Some(cookie.clone()));
        assert!(sign_in.redeem(code, &verifier).await.is_none());
        let expired = sign_in.issue(challenge, cookie).await.unwrap();
        sign_in.0.lock().await.get_mut(&expired).unwrap().expires = Instant::now();
        assert!(sign_in.redeem(expired, &verifier).await.is_none());
    }

    #[test]
    fn rejects_redirect_injection_and_unrelated_cookies() {
        let good = "a".repeat(43);
        assert!(parameters(Some(format!("state={good}&challenge={good}"))).is_some());
        assert!(parameters(Some(format!("state={good}&challenge={good}&rd=other"))).is_none());
        let mut headers = HeaderMap::new();
        headers.insert(
            header::COOKIE,
            HeaderValue::from_static("tracking=never; __Host-kraken_ntka=approved"),
        );
        assert_eq!(
            ticket(&headers).unwrap(),
            "__Host-kraken_ntka=approved; Path=/; Secure; HttpOnly; SameSite=Lax"
        );
        headers.insert(
            header::COOKIE,
            HeaderValue::from_static("__Host-kraken_ntka=a; __Host-kraken_ntka=b"),
        );
        assert!(ticket(&headers).is_none());
    }

    #[test]
    fn preserves_signed_oauth_proxy_ticket() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::COOKIE,
            HeaderValue::from_static(
                "tracking=ignored; __Host-kraken_owner_ticket=payload==|1796954325|signature=",
            ),
        );
        assert_eq!(
            ticket(&headers).unwrap(),
            "__Host-kraken_owner_ticket=payload==|1796954325|signature=; Path=/; Secure; HttpOnly; SameSite=Lax"
        );

        headers.insert(
            "x-kraken-native-renewed-ticket",
            HeaderValue::from_static("__Host-kraken_owner_ticket=renewed=|1796954326|signature=; Path=/; Secure; HttpOnly"),
        );
        assert_eq!(
            ticket(&headers).unwrap(),
            "__Host-kraken_owner_ticket=renewed=|1796954326|signature=; Path=/; Secure; HttpOnly; SameSite=Lax"
        );
    }
}
