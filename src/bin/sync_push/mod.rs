use super::remote_workspaces::{check_owner_file, read_private};
use axum::body::Bytes;
use axum::http::{Request, StatusCode, Uri};
use http_body_util::Full;
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::{client::legacy::Client as HttpClient, rt::TokioExecutor};
use kraken::client_protocol::{PushEndpoint, PushSubscription};
use kraken::device_access::Grant;
use kraken::projects::write_private;
use serde::{Deserialize, Serialize};
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use webpush::{Client, Keys, Subscription, VapidKey};

const MAX_SUBSCRIPTIONS: usize = 16;
const MAX_ENDPOINT: usize = 2048;
const MAX_CONFIG: u64 = 4096;
const MAX_STATE: u64 = 96 * 1024;
const NOTICE_TTL: Duration = Duration::from_secs(10 * 60);

#[derive(Clone)]
pub(super) struct Push {
    registry: Arc<Registry>,
    device: Option<String>,
    notices: mpsc::Sender<Notice>,
    pub(super) public_key: String,
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
struct Registration {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    device: Option<String>,
    #[serde(flatten)]
    subscription: PushSubscription,
}

struct Registry {
    file: PathBuf,
    devices: Option<PathBuf>,
    subscriptions: Mutex<Vec<Registration>>,
    _lock: File,
}

struct Notice {
    title: String,
    subscriptions: Vec<Registration>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    private_key: String,
    contact: String,
}

impl Push {
    pub(super) fn open(dir: &Path, devices: Option<PathBuf>) -> io::Result<Self> {
        let connector = HttpsConnectorBuilder::new()
            .with_webpki_roots()
            .https_only()
            .enable_http1()
            .build();
        let http = HttpClient::builder(TokioExecutor::new()).build(connector);
        Self::start(dir, devices, move |message| {
            let http = http.clone();
            async move {
                let request = message.map(|body| Full::new(Bytes::from(body)));
                tokio::time::timeout(Duration::from_secs(5), http.request(request))
                    .await
                    .ok()?
                    .ok()
                    .map(|response| response.status())
            }
        })
    }

    fn start<F, R>(dir: &Path, devices: Option<PathBuf>, send: F) -> io::Result<Self>
    where
        F: Fn(Request<Vec<u8>>) -> R + Send + Sync + 'static,
        R: Future<Output = Option<StatusCode>> + Send + 'static,
    {
        let registry = Arc::new(Registry::open(dir, devices)?);
        let config: Config =
            serde_json::from_slice(&read_private(&dir.join("vapid.json"), MAX_CONFIG)?)
                .map_err(|_| invalid("Invalid Web Push VAPID file"))?;
        let key: VapidKey = config
            .private_key
            .parse()
            .map_err(|_| invalid("Invalid Web Push VAPID key"))?;
        let valid_contact = config.contact.len() <= 256
            && !config
                .contact
                .chars()
                .any(|ch| ch.is_whitespace() || ch.is_control())
            && (config
                .contact
                .strip_prefix("mailto:")
                .is_some_and(|mail| mail.contains('@'))
                || config
                    .contact
                    .parse::<Uri>()
                    .is_ok_and(|uri| uri.scheme_str() == Some("https") && uri.host().is_some()));
        if !valid_contact {
            return Err(invalid("The Web Push contact needs a mailto or HTTPS URI"));
        }
        let delivery = Client::new(key, config.contact)
            .map_err(|_| invalid("The Web Push contact needs a mailto or HTTPS URI"))?
            .with_ttl(NOTICE_TTL);
        let public_key = delivery.public_key().to_owned();
        let (notices, mut inbox) = mpsc::channel::<Notice>(64);
        let stored = Arc::clone(&registry);
        tokio::spawn(async move {
            while let Some(notice) = inbox.recv().await {
                Self::deliver_notice(&stored, &delivery, &send, notice).await;
            }
        });
        Ok(Self {
            registry,
            device: None,
            notices,
            public_key,
        })
    }

    pub(super) fn bind_device(&mut self, grant: &Grant) {
        self.device = Some(grant.id().to_owned());
    }

    pub(super) fn subscribed(&self, endpoint: &PushEndpoint) -> io::Result<bool> {
        let rows = self.registry.rows()?;
        Ok(rows.iter().any(|row| {
            row.device == self.device
                && row.subscription.endpoint == *endpoint
                && self.registry.allowed(row)
        }))
    }

    pub(super) fn subscribe(&self, subscription: PushSubscription) -> io::Result<()> {
        validate(&subscription)?;
        let next = Registration {
            device: self.device.clone(),
            subscription,
        };
        self.registry.change(|rows| {
            if !self.registry.allowed(&next) {
                return Err(invalid("Web Push requires an approved device"));
            }
            rows.retain(|row| self.registry.allowed(row));
            if let Some(existing) = rows
                .iter_mut()
                .find(|row| row.subscription.endpoint == next.subscription.endpoint)
            {
                if existing.device != next.device {
                    return Err(invalid(
                        "This notification endpoint belongs to a different device",
                    ));
                }
                if *existing == next {
                    return Ok(false);
                }
                *existing = next;
            } else {
                if rows.len() >= MAX_SUBSCRIPTIONS {
                    return Err(io::Error::other(
                        "Kraken has reached its notification device limit",
                    ));
                }
                rows.push(next);
            }
            Ok(true)
        })
    }

    pub(super) fn unsubscribe(&self, endpoint: &PushEndpoint) -> io::Result<()> {
        self.registry
            .remove(|row| row.device == self.device && row.subscription.endpoint == *endpoint)
    }

    pub(super) fn notify(&self, chat_title: &str) {
        let Ok(rows) = self.registry.rows() else {
            return;
        };
        if rows.is_empty() {
            return;
        }
        let title = chat_title
            .chars()
            .filter(|ch| !ch.is_control())
            .take(160)
            .collect();
        let notice = Notice {
            title,
            subscriptions: rows.clone(),
        };
        let _ = self.notices.try_send(notice);
    }

    async fn deliver_notice<F, R>(
        registry: &Arc<Registry>,
        delivery: &Client,
        send: &F,
        notice: Notice,
    ) where
        F: Fn(Request<Vec<u8>>) -> R + Send + Sync + 'static,
        R: Future<Output = Option<StatusCode>> + Send + 'static,
    {
        let Ok(payload) = serde_json::to_vec(&serde_json::json!({"title":notice.title})) else {
            return;
        };
        let mut sends = tokio::task::JoinSet::new();
        for subscription in notice.subscriptions {
            if !registry
                .rows()
                .is_ok_and(|rows| rows.contains(&subscription))
                || !registry.allowed(&subscription)
            {
                continue;
            }
            let Ok(message) =
                delivery.request(&web_subscription(&subscription.subscription), &payload)
            else {
                continue;
            };
            let delivery = send(message);
            sends.spawn(async move { (subscription, delivery.await) });
        }
        while let Some(result) = sends.join_next().await {
            if let Ok((subscription, Some(StatusCode::NOT_FOUND | StatusCode::GONE))) = result {
                let registry = Arc::clone(registry);
                let _ = tokio::task::spawn_blocking(move || {
                    registry.remove(|row| *row == subscription)
                })
                .await;
            }
        }
    }
}

impl Registry {
    fn open(dir: &Path, devices: Option<PathBuf>) -> io::Result<Self> {
        let info = std::fs::symlink_metadata(dir)?;
        if !dir.is_absolute()
            || !info.is_dir()
            || info.uid() != unsafe { libc::geteuid() }
            || info.mode() & 0o777 != 0o700
        {
            return Err(invalid(
                "Web Push requires an owner-only state directory (0700)",
            ));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(dir.join(".writer.lock"))?;
        check_owner_file(&lock)?;
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::other(
                "The Web Push directory already has a writer",
            ));
        }
        // A pre-enrollment subscription has no verified recipient. Preserve it
        // separately and require a fresh opt-in for device-bound title pushes.
        let file = dir.join(if devices.is_some() {
            "device-subscriptions.json"
        } else {
            "subscriptions.json"
        });
        let subscriptions: Vec<Registration> = match read_private(&file, MAX_STATE) {
            Ok(bytes) => {
                serde_json::from_slice(&bytes).map_err(|_| invalid("Invalid Web Push registry"))?
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error),
        };
        if subscriptions.len() > MAX_SUBSCRIPTIONS
            || subscriptions
                .iter()
                .any(|row| validate(&row.subscription).is_err())
        {
            return Err(invalid("Invalid Web Push registry"));
        }
        Ok(Self {
            file,
            devices,
            subscriptions: Mutex::new(subscriptions),
            _lock: lock,
        })
    }

    fn allowed(&self, row: &Registration) -> bool {
        match (&self.devices, &row.device) {
            (Some(root), Some(device)) => Grant::notification_allowed(root, device),
            (None, None) => true,
            _ => false,
        }
    }

    fn rows(&self) -> io::Result<std::sync::MutexGuard<'_, Vec<Registration>>> {
        self.subscriptions
            .lock()
            .map_err(|_| io::Error::other("Web Push registry unavailable"))
    }

    fn change(
        &self,
        update: impl FnOnce(&mut Vec<Registration>) -> io::Result<bool>,
    ) -> io::Result<()> {
        let mut rows = self.rows()?;
        let mut next = rows.clone();
        if update(&mut next)? {
            write_private(
                &self.file,
                &serde_json::to_vec(&next).map_err(io::Error::other)?,
            )?;
            *rows = next;
        }
        Ok(())
    }

    fn remove(&self, matches: impl Fn(&Registration) -> bool) -> io::Result<()> {
        self.change(|rows| {
            let before = rows.len();
            rows.retain(|row| !matches(row));
            Ok(before != rows.len())
        })
    }
}

fn web_subscription(subscription: &PushSubscription) -> Subscription {
    Subscription {
        endpoint: subscription.endpoint.0.clone(),
        keys: Keys {
            p256dh: subscription.p256dh.clone(),
            auth: subscription.auth.clone(),
        },
    }
}

fn validate(subscription: &PushSubscription) -> io::Result<()> {
    let invalid_subscription = || invalid("Invalid Web Push subscription");
    let endpoint = &subscription.endpoint.0;
    if endpoint.len() > MAX_ENDPOINT
        || endpoint.contains('#')
        || subscription.p256dh.len() > 88
        || subscription.auth.len() > 24
    {
        return Err(invalid_subscription());
    }
    let uri: Uri = endpoint.parse().map_err(|_| invalid_subscription())?;
    let trusted_host = uri.host().is_some_and(|host| {
        host.ends_with(".push.apple.com")
            || host == "fcm.googleapis.com"
            || host == "updates.push.services.mozilla.com"
    });
    if uri.scheme_str() != Some("https")
        || !trusted_host
        || uri.port().is_some_and(|port| port.as_u16() != 443)
        || uri
            .authority()
            .is_some_and(|authority| authority.as_str().contains('@'))
        || uri.path() == "/"
    {
        return Err(invalid_subscription());
    }
    web_subscription(subscription)
        .validate()
        .map_err(|_| invalid_subscription())
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::remote_workspaces::StoredChat;
    use crate::{App, Auth, ChatRoom, Conversations, SharedChat, fixture_chat};
    use kraken::client_protocol::{
        Approval, ChatUpdate, Command, NativeInteraction, Reply, Turn, TurnStatus,
    };
    use std::os::unix::fs::DirBuilderExt;
    use uuid::Uuid;
    use webpush::UserAgent;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> io::Result<Self> {
            let root = std::env::temp_dir().join(format!("kraken-push-{}", Uuid::new_v4()));
            std::fs::DirBuilder::new().mode(0o700).create(&root)?;
            let config = serde_json::json!({
                "private_key": VapidKey::generate().to_base64(),
                "contact": "mailto:owner@example.invalid",
            });
            write_private(&root.join("vapid.json"), &serde_json::to_vec(&config)?)?;
            Ok(Self(root))
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn subscription(browser: &UserAgent, endpoint: &str) -> PushSubscription {
        let browser_subscription = browser.subscription(endpoint);
        PushSubscription {
            endpoint: PushEndpoint(browser_subscription.endpoint),
            p256dh: browser_subscription.keys.p256dh,
            auth: browser_subscription.keys.auth,
        }
    }

    #[tokio::test]
    async fn disowned_devices_get_no_more_chat_titles_even_for_queued_pushes() -> io::Result<()> {
        let scratch = Scratch::new()?;
        let directory = scratch.0.join("devices");
        kraken::device_access::prepare(&directory)?;
        let (outbound, mut inbox) = mpsc::channel::<String>(8);
        let push = Push::start(&scratch.0, Some(directory.clone()), move |message| {
            let outbound = outbound.clone();
            async move {
                outbound
                    .send(message.uri().path().to_owned())
                    .await
                    .unwrap();
                Some(StatusCode::CREATED)
            }
        })?;
        let register = |name: &str| -> io::Result<(String, Push, PushSubscription)> {
            let identity = serde_json::from_value(serde_json::json!({
                "key": Uuid::new_v4().simple().to_string().repeat(2), "name": name
            }))?;
            let grant = Grant::hosted(&directory, &identity)?;
            let id = grant.id().to_owned();
            kraken::device_access::administer(
                &directory,
                true,
                &["approve".into(), id.clone(), name.into()],
            )?;
            let mut sender = push.clone();
            sender.bind_device(&grant);
            let row = subscription(
                &UserAgent::generate(),
                &format!("https://web.push.apple.com/{name}"),
            );
            sender.subscribe(row.clone())?;
            Ok((id, sender, row))
        };
        let (id, phone, first) = register("phone")?;
        let (_, desk, second) = register("desk")?;
        assert!(phone.subscribed(&first.endpoint)? && desk.subscribed(&second.endpoint)?);
        assert!(!desk.subscribed(&first.endpoint)?);
        assert!(desk.subscribe(first.clone()).is_err());
        assert!(push.subscribe(first.clone()).is_err());
        let saved: Vec<Registration> = serde_json::from_slice(&read_private(
            &scratch.0.join("device-subscriptions.json"),
            MAX_STATE,
        )?)?;
        assert_eq!(saved.len(), 2);
        // The sender hasn't polled the queue yet on this single-thread runtime.
        push.notify("Queued before disown");
        kraken::device_access::administer(&directory, true, &["disown".into(), id])?;
        push.notify("After disown");
        assert!(!phone.subscribed(&first.endpoint)?);
        assert!(phone.subscribe(first).is_err());
        assert_eq!(
            saved
                .iter()
                .filter(|row| push.registry.allowed(row))
                .count(),
            1
        );
        drop((push, phone, desk));
        tokio::time::timeout(Duration::from_secs(2), async {
            assert_eq!(inbox.recv().await.as_deref(), Some("/desk"));
            assert_eq!(inbox.recv().await.as_deref(), Some("/desk"));
            assert!(inbox.recv().await.is_none());
        })
        .await
        .unwrap();
        Ok(())
    }

    #[test]
    fn subscriptions_only_allow_https_provider_endpoints_and_valid_keys() {
        let browser = UserAgent::generate();
        for endpoint in [
            "https://web.push.apple.com/abc",
            "https://fcm.googleapis.com/fcm/send/abc",
            "https://updates.push.services.mozilla.com/wpush/v2/abc",
        ] {
            assert!(validate(&subscription(&browser, endpoint)).is_ok());
        }
        for endpoint in [
            "http://web.push.apple.com/abc",
            "https://web.push.apple.com:444/abc",
            "https://web.push.apple.com.evil.invalid/abc",
            "https://account@web.push.apple.com/abc",
            "https://127.0.0.1/abc",
            "https://web.push.apple.com/abc#fragment",
            "https://web.push.apple.com/",
        ] {
            assert!(
                validate(&subscription(&browser, endpoint)).is_err(),
                "{endpoint}"
            );
        }
        let mut invalid = subscription(&browser, "https://web.push.apple.com/abc");
        invalid.p256dh = "abc".into();
        assert!(validate(&invalid).is_err());
        assert!(!format!("{invalid:?}").contains("apple.com"));
    }

    #[tokio::test]
    async fn registered_phone_gets_only_titles_for_live_updates_after_its_socket_disconnects()
    -> io::Result<()> {
        let scratch = Scratch::new()?;
        let (outbound, mut inbox) = mpsc::channel::<Request<Vec<u8>>>(8);
        let push = Push::start(&scratch.0, None, move |message| {
            let outbound = outbound.clone();
            async move {
                let expired = message.uri().path().ends_with("/expired");
                outbound.send(message).await.unwrap();
                Some(if expired {
                    StatusCode::GONE
                } else {
                    StatusCode::CREATED
                })
            }
        })?;
        let mut state = SharedChat::new(fixture_chat(false), StoredChat::default());
        state.chat.title = "Fixture work".into();
        state.push = Some(push.clone());
        let room = Arc::new(ChatRoom::new(state));
        let app = App {
            origin: "https://kraken.example.invalid".parse().unwrap(),
            auth: Auth::NtkaProxy {
                proxy_key: [7; 32],
                owner_subject: "fixture-owner".parse().unwrap(),
            },
            installation: None,
            connections: Arc::new(tokio::sync::Semaphore::new(8)),
            leases: Default::default(),
            native_sign_in: Default::default(),
            conversations: Conversations::Development(Arc::clone(&room)),
            audited: false,
            operations: Default::default(),
            push: Some(push),
        };
        let browser = UserAgent::generate();
        let browser_subscription = subscription(&browser, "https://web.push.apple.com/phone");
        let mut socket = None;
        let (reply, _) = app
            .command(
                Command::PushSettings { endpoint: None },
                "settings",
                &mut socket,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(matches!(
            reply,
            Reply::PushSettings {
                public_key: Some(_),
                subscribed: false
            }
        ));
        let (reply, _) = app
            .command(
                Command::SubscribePush {
                    subscription: browser_subscription.clone(),
                },
                "subscribe",
                &mut socket,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(reply, Reply::Accepted);
        assert_eq!(
            read_private(&scratch.0.join("subscriptions.json"), MAX_STATE)
                .map(|bytes| serde_json::from_slice::<Vec<PushSubscription>>(&bytes).unwrap())?,
            vec![browser_subscription.clone()]
        );
        app.command(
            Command::OpenChat {
                chat_id: "shared-chat".into(),
                after: None,
            },
            "open",
            &mut socket,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(room.events.receiver_count(), 1);
        drop(socket);
        assert_eq!(room.events.receiver_count(), 0);
        {
            let mut state = room.state.lock().await;
            state.publish(
                &room.events,
                ChatUpdate::ApprovalRequested {
                    approval: Approval {
                        approval_id: "private-approval".into(),
                        turn_id: "private-turn".into(),
                        summary: "private approval detail".into(),
                        command: Some("private command".into()),
                    },
                },
            );
            for status in [
                TurnStatus::Running,
                TurnStatus::Completed,
                TurnStatus::Completed,
                TurnStatus::Stopped,
            ] {
                state.publish(
                    &room.events,
                    ChatUpdate::TurnChanged {
                        turn: Turn {
                            turn_id: "private-turn".into(),
                            status,
                            message: Some("private text".into()),
                        },
                    },
                );
            }
            state.set_native_interaction(
                &room.events,
                Some(NativeInteraction::Command {
                    request: 3,
                    details: "private mac detail".into(),
                    command: Some("private mac command".into()),
                    choices: Default::default(),
                }),
                true,
            );
            state.set_turn(&room.events, "next-turn", TurnStatus::Failed);
        }
        for _ in 0..4 {
            let message = tokio::time::timeout(Duration::from_secs(2), inbox.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(message.uri().path(), "/phone");
            assert_eq!(message.headers()["content-encoding"], "aes128gcm");
            assert_eq!(message.headers()["ttl"], "600");
            assert!(
                message.headers()["authorization"]
                    .to_str()
                    .unwrap()
                    .starts_with("vapid ")
            );
            let payload = browser.decrypt(message.body()).unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&payload).unwrap(),
                serde_json::json!({"title":"Fixture work"})
            );
        }
        let mut socket = None;
        app.command(
            Command::UnsubscribePush {
                endpoint: browser_subscription.endpoint.clone(),
            },
            "unsubscribe",
            &mut socket,
            None,
            None,
        )
        .await
        .unwrap();
        let (reply, _) = app
            .command(
                Command::PushSettings {
                    endpoint: Some(browser_subscription.endpoint),
                },
                "settings",
                &mut socket,
                None,
                None,
            )
            .await
            .unwrap();
        assert!(matches!(
            reply,
            Reply::PushSettings {
                subscribed: false,
                ..
            }
        ));
        let expired = subscription(&browser, "https://web.push.apple.com/expired");
        let push = app.push.as_ref().unwrap();
        push.subscribe(expired.clone())?;
        {
            let mut state = room.state.lock().await;
            state.set_turn(&room.events, "third-turn", TurnStatus::Completed);
        }
        let message = tokio::time::timeout(Duration::from_secs(2), inbox.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(message.uri().path(), "/expired");
        tokio::time::timeout(Duration::from_secs(2), async {
            while push.subscribed(&expired.endpoint).unwrap() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(inbox.try_recv().is_err());
        Ok(())
    }
}
