use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::{Router, routing::get};
use kraken::client_protocol::{
    ApprovalResolution, Chat, ChatSequence, ChatSnapshot, ChatUpdate, ChatVendor, Command,
    ErrorCode, GoalChange, Item, ItemKind, ModelChoice, ModelSelection, NativeDecision,
    BoundNativeInteraction, NativeInteraction, OpenSync, Position, Project, Reply, Sequence, ServerFrame, Turn, TurnStatus,
    Version,
};
use kraken::engine::{CLAUDE_MODEL_PREFIX, ClaudeSetup};
use kraken::sync_engine::{ChatProvider, EngineChat};
use kraken::sync_proto::{self, SUBPROTOCOL as PROTOBUF_PROTOCOL};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::env;
use std::future;
use std::io;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::TryRecvError;
use std::time::{Duration, Instant};
mod desktop_client;
mod chat_moves;
mod linked_history;
mod native_history;
mod native_sign_in;
mod remote_chat;
mod remote_codex;
mod remote_providers;
mod remote_workspaces;
mod sync_audit;
mod sync_auth;
mod edge_socket;
#[cfg(test)]
#[path = "edge_socket/flow.rs"]
mod edge_flow;
mod sync_private_push;
mod operation_receipts;
mod sync_push;
mod native_skill_review;
mod phone_attachments;
use native_skill_review::{ReviewedSkills, SkillSession, explicit_skill_candidate, skill_operation_for_followup};
use desktop_client::{
    CreationReceipt, DesktopClient, Failure as DesktopFailure, Followup, FollowupMode, NativeModel,
    QueueView, Receipt, Target, View as DesktopView,
};
use native_history::{NativeHistory, NativeSource, NativeTranscript, created_chat};
use remote_providers::RemoteProviders;
use remote_workspaces::{
    MAX_NATIVE_CREATIONS, MAX_STORED_ITEMS, MAX_STORED_TEXT_BYTES, NativeCreation, StoredChat,
    WorkspaceStore,
};
use sync_audit::{Actor, AuditLog};
use sync_auth::{Auth, single_header};
use sync_push::Push;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Semaphore, broadcast, mpsc, watch};
use uuid::Uuid;

const PROTOCOL: &str = "kraken.v1";
const PROJECT_ID: &str = "sync-fixture";
const CHAT_ID: &str = "shared-chat";
const FRAME_LIMIT: usize = 64 * 1024;
const MESSAGE_LIMIT: usize = 8 * 1024;
const REPLAY_LIMIT: usize = 64;
const SOCKET_QUEUE_LIMIT: usize = 16;
const CONCURRENT_STOPS: usize = 4;
const ITEM_LIMIT: usize = 32;
const TEXT_REPLY_LIMIT: usize = 24 * 1024;
const TEXT_SNAPSHOT_BUDGET: usize = FRAME_LIMIT - 4096;
const NATIVE_HISTORY_PAGE_SIZE: usize = 16;
const NATIVE_CHAT_PREFIX: &str = "native:";
const NATIVE_ROOM_LIMIT: usize = 24;
const NATIVE_POLL_INTERVAL: Duration = Duration::from_millis(650);
const NATIVE_MODEL_TTL: Duration = Duration::from_secs(45);
const NATIVE_CREATE_TIMEOUT: Duration = Duration::from_secs(6);
const NATIVE_OPERATION_TIMEOUT: Duration = Duration::from_secs(6);
const NATIVE_FOLLOWUP_START_GRACE: Duration = Duration::from_millis(1800);
const TURN_GONE: CommandError = (ErrorCode::Conflict, "The turn is no longer running");
const NATIVE_IDLE_LIFETIME: Duration = Duration::from_secs(30);
const RECEIPT_GRACE: Duration = Duration::from_secs(8);
const SUBMISSION_START_LIMIT: Duration = Duration::from_secs(25);
const NTKA_SOCKET_LIFETIME: Duration = Duration::from_secs(60);
const WORKSPACE_SOCKET_LIFETIME: Duration = Duration::from_secs(20);
const LEASE_PROTOCOL_PREFIX: &str = "kraken.lease.";
const LEASE_HEADER: &str = "x-kraken-socket-lease";
type SocketLeases = Arc<Mutex<HashMap<Uuid, watch::Sender<tokio::time::Instant>>>>;

#[derive(Clone)]
struct App {
    origin: HeaderValue,
    auth: Auth,
    installation: Option<Installation>,
    connections: Arc<Semaphore>,
    leases: SocketLeases,
    native_sign_in: native_sign_in::NativeSignIn,
    conversations: Conversations,
    audited: bool,
    operations: Arc<operation_receipts::OperationReceipts>,
    push: Option<Push>,
}

#[derive(Clone)]
struct Installation {
    id: Uuid,
    name: String,
}

impl Installation {
    fn configured() -> Result<Option<Self>, Box<dyn std::error::Error>> {
        let id = match env::var("KRAKEN_SYNC_INSTALLATION_ID") {
            Ok(id) => Uuid::parse_str(&id)?,
            Err(env::VarError::NotPresent) => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let name = env::var("KRAKEN_SYNC_INSTALLATION_NAME")?;
        let name = name.trim();
        if id.is_nil() || name.is_empty() || name.len() > 120 || name.chars().any(char::is_control) {
            return Err("Configure a nonzero installation UUID and a display name".into());
        }
        Ok(Some(Self { id, name: name.into() }))
    }
}

#[derive(Clone)]
enum Conversations {
    Development(Arc<ChatRoom>),
    Workspaces(Arc<WorkspaceChats>),
}

struct ChatRoom {
    state: Mutex<SharedChat>,
    events: broadcast::Sender<LiveUpdate>,
}

struct WorkspaceChats {
    devices: PathBuf,
    store: Arc<WorkspaceStore>,
    providers: RemoteProviders,
    chats: HashMap<String, Arc<ChatRoom>>,
    native_history: Option<Arc<NativeHistory>>,
    native_audit: Option<Arc<std::sync::Mutex<AuditLog>>>,
    desktop: Arc<DesktopClient>,
    linked_desktops: HashMap<String, Arc<DesktopClient>>,
    chat_moves: chat_moves::ChatMoves,
    native_rooms: Mutex<HashMap<String, Arc<NativeRoom>>>,
    native_creations: HashMap<String, Mutex<VecDeque<NativeCreation>>>,
    private_push: Option<mpsc::Sender<()>>,
    push: Option<Push>,
}

struct NativeRoom {
    room: ChatRoom,
    target: Target,
    source: Arc<std::sync::Mutex<Option<NativeSource>>>,
    reserved_engine: Option<String>,
    scope: NativeScope,
    desktop: Arc<DesktopClient>,
}

#[derive(Default)]
struct NativeTail {
    archived: bool,
    update: Option<(Vec<Item>, bool)>,
}

#[derive(Clone)]
struct NativeScope {
    chat_id: String,
    project_id: String,
    workspace: PathBuf,
    namespace: PathBuf,
}

#[derive(Clone)]
struct NativeSubmission {
    id: String,
    engine: String,
    since: Instant,
    confirmed: bool,
    observed_running: bool,
    last_item: Option<String>,
}

struct NativeModelCatalog {
    engine: String,
    fetched: Instant,
    choices: Vec<ModelChoice>,
    incomplete: bool,
}

#[derive(Clone)]
struct Publication {
    position: Position,
    frame: Arc<ServerFrame>,
}

#[derive(Clone)]
enum LiveUpdate {
    Chat(Publication),
    StorageUnavailable,
    SnapshotRequired,
}

struct Subscription {
    chat_id: String,
    receiver: broadcast::Receiver<LiveUpdate>,
    through: Position,
    skills: Arc<SkillSession>,
    uploads: Arc<Mutex<phone_attachments::Uploads>>,
}

impl Subscription {
    fn command_scope(&self) -> Self {
        Self {
            chat_id: self.chat_id.clone(),
            receiver: self.receiver.resubscribe(),
            through: self.through.clone(),
            skills: self.skills.clone(),
            uploads: self.uploads.clone(),
        }
    }

    async fn receive(subscription: &mut Option<Self>) -> Option<LiveUpdate> {
        let Some(subscription) = subscription else {
            return future::pending().await;
        };
        loop {
            let update = match subscription.receiver.recv().await {
                Ok(update) => update,
                Err(error) => {
                    let reason = match error {
                        broadcast::error::RecvError::Lagged(_) => "event_gap",
                        broadcast::error::RecvError::Closed => "disconnected",
                    };
                    kraken::communication_log::Context::default().record("gateway_socket", "subscription", reason);
                    return None;
                }
            };
            match update {
                LiveUpdate::Chat(event)
                    if event.position.stream_id == subscription.through.stream_id
                        && event.position.sequence > subscription.through.sequence =>
                {
                    subscription.through = event.position.clone();
                    return Some(LiveUpdate::Chat(event));
                }
                LiveUpdate::Chat(_) => {}
                LiveUpdate::SnapshotRequired => return Some(LiveUpdate::SnapshotRequired),
                LiveUpdate::StorageUnavailable => return Some(LiveUpdate::StorageUnavailable),
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Encoding {
    Json,
    Protobuf,
}

impl Encoding {
    fn protocol(self) -> &'static str {
        match self {
            Self::Json => PROTOCOL,
            Self::Protobuf => PROTOBUF_PROTOCOL,
        }
    }

    fn decode(self, message: Message) -> Option<(String, Result<Command, CommandError>)> {
        let (id, command) = match (self, message) {
            (Self::Json, Message::Text(text)) => {
                let mut value: serde_json::Value = serde_json::from_str(&text).ok()?;
                if value.get("version")?.as_u64()? != 1 {
                    return None;
                }
                let fields = value.as_object_mut()?;
                let id = fields.remove("request_id")?.as_str()?.to_owned();
                (id, fields.remove("command").unwrap_or_default())
            }
            (Self::Protobuf, Message::Binary(bytes)) => sync_proto::decode_request(&bytes)?,
            _ => return None,
        };
        if id.is_empty() || id.len() > 128 {
            return None;
        }
        let command = serde_json::from_value(command).map_err(|error| {
            if error.to_string().starts_with("unknown variant") {
                (ErrorCode::Unsupported, "Command is unavailable")
            } else {
                (ErrorCode::InvalidRequest, "Invalid command")
            }
        });
        Some((id, command))
    }

    fn encode(self, frame: &ServerFrame) -> Message {
        match self {
            Self::Json => Message::Text(
                serde_json::to_string(frame)
                    .expect("serialize server frame")
                    .into(),
            ),
            Self::Protobuf => Message::Binary(sync_proto::encode_server_frame(frame).into()),
        }
    }
}

struct SharedChat {
    chat: Chat,
    engine: Option<EngineChat>,
    connection_check: bool,
    sequence: ChatSequence,
    history: VecDeque<Publication>,
    items: VecDeque<Item>,
    truncated: bool,
    turn: Option<Turn>,
    model: Option<ModelSelection>,
    audit: Option<AuditLog>,
    text_job: Option<tokio::task::AbortHandle>,
    storage_failed: bool,
    native_engine: Option<String>,
    native_turn: Option<(String, String)>,
    native_models: Option<NativeModelCatalog>,
    native_interaction: Option<BoundNativeInteraction>,
    native_deciding: Option<String>,
    native_plan: Option<String>,
    native_queue: QueueView,
    native_submission: Option<NativeSubmission>,
    native_epoch: u64,
    native_requests: VecDeque<String>,
    private_push: Option<mpsc::Sender<()>>,
    push: Option<Push>,
    notified: VecDeque<String>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    if env::args_os().nth(1).is_some_and(|arg| arg == "--build-revision") {
        println!("{}", option_env!("KRAKEN_BUILD_REVISION").unwrap_or("unrecorded"));
        return Ok(());
    }
    let result = run().await;
    kraken::communication_log::flush();
    result
}

async fn run() -> Result<(), Box<dyn std::error::Error>> {
    if env::args_os().nth(1).is_some_and(|arg| arg == "devices") {
        let state = PathBuf::from(env::args_os().nth(2).ok_or("Use devices ABSOLUTE_STATE_DIR list | approve DEVICE_ID NAME | disown DEVICE_ID")?);
        kraken::device_access::private_dir(&state)?;
        let devices = state.join("devices");
        kraken::device_access::prepare(&devices)?;
        kraken::device_access::administer(&devices, true, &env::args().skip(3).collect::<Vec<_>>())?;
        return Ok(());
    }
    let port = env::var("KRAKEN_SYNC_PORT")
        .unwrap_or_else(|_| "8788".into())
        .parse::<u16>()?;
    let origin =
        env::var("KRAKEN_SYNC_ORIGIN").unwrap_or_else(|_| format!("http://127.0.0.1:{port}"));
    let auth = Auth::load(&origin)?;
    let edge_socket = env::var_os("KRAKEN_SYNC_SOCKET").map(PathBuf::from);
    if edge_socket.is_some() && (!auth.uses_ntka() || env::var_os("KRAKEN_SYNC_PORT").is_some()) {
        return Err("The private edge socket requires ntka and no TCP port".into());
    }
    let audit_path = env::var_os("KRAKEN_SYNC_APPROVAL_AUDIT");
    let connection_check = env::var("KRAKEN_SYNC_CONNECTION_CHECK").as_deref() == Ok("1");
    let private_push = if env::var_os("KRAKEN_SYNC_PRIVATE_PUSH_RUNNER").is_some() {
        if !auth.uses_ntka() || connection_check {
            return Err("Private notifications require the owner-authenticated Mac gateway".into());
        }
        Some(sync_private_push::start(&configured_path("KRAKEN_SYNC_PRIVATE_PUSH_RUNNER")?).await?)
    } else {
        None
    };
    let push = if let Some(directory) = env::var_os("KRAKEN_SYNC_PUSH_DIR") {
        if !auth.uses_ntka() || connection_check {
            return Err("Web Push requires the owner-authenticated chat gateway".into());
        }
        let devices = if env::var("KRAKEN_SYNC_ENGINE").as_deref() == Ok("claude-chat-only") {
            Some(configured_path("KRAKEN_SYNC_STATE_DIR")?.join("devices"))
        } else { None };
        Some(Push::open(Path::new(&directory), devices)?)
    } else {
        None
    };
    if connection_check
        && (!auth.uses_ntka()
            || audit_path.is_some()
            || env::var_os("KRAKEN_SYNC_ENGINE").is_some())
    {
        return Err(
            "A connection check requires ntka and must run without a provider or audit store"
                .into(),
        );
    }
    if audit_path.is_some() && !auth.uses_ntka() {
        return Err("Audited approvals require trusted ntka authentication".into());
    }
    let audit = audit_path
        .map(|path| AuditLog::open(PathBuf::from(path).as_path()))
        .transpose()?;
    let audited = audit.is_some();
    let native_control = env::var("KRAKEN_SYNC_NATIVE_CONTROL").as_deref() == Ok("1");
    let conversations = if env::var("KRAKEN_SYNC_ENGINE").as_deref() == Ok("claude-chat-only") {
        if !auth.uses_ntka() || native_control != audited {
            return Err("Mac workspace mode requires ntka. Native control and its audit file must be enabled together.".into());
        }
        Conversations::Workspaces(Arc::new(
            WorkspaceChats::open(
                &configured_path("KRAKEN_SYNC_WORKSPACES_FILE")?,
                &configured_path("KRAKEN_SYNC_STATE_DIR")?,
                env::var_os("KRAKEN_SYNC_CLAUDE").map(PathBuf::from),
                env::var_os("KRAKEN_SYNC_CODEX").map(PathBuf::from),
                private_push,
                push.clone(),
                audit,
            )
            .await?,
        ))
    } else {
        if native_control { return Err("Native control requires Mac workspace mode".into()); }
        let mut state = SharedChat::new(fixture_chat(connection_check), StoredChat::default());
        state.private_push = private_push;
        state.push.clone_from(&push);
        state.engine = configured_engine()?;
        state.audit = audit;
        state.connection_check = connection_check;
        if let Some(engine) = state.engine.as_mut().filter(|_| audited) {
            engine.enable_approvals();
        }
        if connection_check {
            state.items.push_back(Item {
                item_id: "connection-check".into(),
                turn_id: "connection-check".into(),
                kind: ItemKind::Status,
                tool_call_id: None,
                text: "Connected to your laptop. This is a connection check.".into(),
            });
        }
        let uses_engine = state.engine.is_some();
        let room = Arc::new(ChatRoom::new(state));
        if uses_engine {
            tokio::spawn(Arc::clone(&room).pump_engine());
        }
        Conversations::Development(room)
    };
    let app = App {
        origin: HeaderValue::from_str(&origin)?,
        auth,
        installation: Installation::configured()?,
        connections: Arc::new(Semaphore::new(8)),
        leases: Default::default(),
        native_sign_in: Default::default(),
        conversations,
        audited,
        operations: Default::default(),
        push,
    };
    let routes = gateway_routes(app);
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let shutdown = async move {
        tokio::select! {
            _ = terminate.recv() => {},
            _ = tokio::signal::ctrl_c() => {},
        }
    };
    if let Some(path) = edge_socket {
        let (listener, _socket_file) = edge_socket::bind(&path)?;
        println!("Kraken sync listening on the private edge socket");
        axum::serve(listener, routes).with_graceful_shutdown(shutdown).await?;
    } else {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
        println!("Kraken sync listening on {}", listener.local_addr()?);
        axum::serve(listener, routes).with_graceful_shutdown(shutdown).await?;
    }
    Ok(())
}

fn gateway_routes(app: App) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/session", get(session_status).post(renew_session))
        .route("/native/authorize", get(native_sign_in::consent).post(native_sign_in::authorize))
        .route("/native/exchange", axum::routing::post(native_sign_in::exchange))
        .route(
            "/app.js",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../../web/sync/app.js"),
                )
            }),
        )
        .route(
            "/protobuf.mjs",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../../web/sync/protobuf.mjs"),
                )
            }),
        )
        .route(
            "/automations.mjs",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../../web/sync/automations.mjs"),
                )
            }),
        )
        .route(
            "/markdown-it.mjs",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../../web/sync/markdown-it.mjs"),
                )
            }),
        )
        .route(
            "/style.css",
            get(|| async {
                asset(
                    "text/css; charset=utf-8",
                    include_str!("../../web/sync/style.css"),
                )
            }),
        )
        .route(
            "/manifest.webmanifest",
            get(|| async {
                asset(
                    "application/manifest+json",
                    include_str!("../../web/sync/manifest.webmanifest"),
                )
            }),
        )
        .route(
            "/service-worker.js",
            get(|| async {
                asset(
                    "text/javascript; charset=utf-8",
                    include_str!("../../web/sync/service-worker.js"),
                )
            }),
        )
        .route(
            "/icon-256.png",
            get(|| async {
                asset(
                    "image/png",
                    include_bytes!("../../web/sync/icon-256.png").as_slice(),
                )
            }),
        )
        .route(
            "/icon-512.png",
            get(|| async {
                asset(
                    "image/png",
                    include_bytes!("../../web/sync/icon-512.png").as_slice(),
                )
            }),
        )
        .route("/healthz", get(|| async { "ok\n" }))
        .route("/v1/socket", get(upgrade))
        .with_state(app)
}

fn configured_engine() -> io::Result<Option<EngineChat>> {
    let provider = match env::var("KRAKEN_SYNC_ENGINE") {
        Err(env::VarError::NotPresent) => return Ok(None),
        Ok(mode) if mode == "codex" => ChatProvider::Codex {
            model: env::var("KRAKEN_SYNC_ENGINE_MODEL")
                .map_err(|_| io::Error::other("Set KRAKEN_SYNC_ENGINE_MODEL for Codex"))?,
            effort: env::var("KRAKEN_SYNC_ENGINE_EFFORT").ok(),
        },
        Ok(mode) if mode == "claude" => ChatProvider::Claude,
        _ => {
            return Err(io::Error::other(
                "KRAKEN_SYNC_ENGINE must be 'codex' or 'claude'",
            ));
        }
    };
    let codex = configured_path("KRAKEN_SYNC_CODEX")?;
    let claude = configured_path("KRAKEN_SYNC_CLAUDE")?;
    let workspace = configured_path("KRAKEN_SYNC_WORKSPACE")?;
    EngineChat::launch(
        codex,
        workspace,
        ClaudeSetup {
            binary: claude,
            config_dir: None,
        },
        provider,
    )
    .map(Some)
}

fn configured_path(name: &str) -> io::Result<PathBuf> {
    env::var_os(name)
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| io::Error::other(format!("Set {name} to an absolute path")))
}

async fn index(State(app): State<App>, headers: HeaderMap) -> Response {
    if let Err(status) = app.auth.authorize_page(&headers) {
        return no_store(status);
    }
    let page = include_str!("../../web/sync/index.html");
    let page = if app.auth.uses_ntka() {
        let root = if matches!(&app.conversations, Conversations::Workspaces(_)) {
            "<html lang=\"en\" data-auth=\"ntka\" data-owner-workspaces=\"true\">"
        } else {
            "<html lang=\"en\" data-auth=\"ntka\">"
        };
        Html(page.replacen("<html lang=\"en\">", root, 1)).into_response()
    } else {
        Html(page).into_response()
    };
    (
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::REFERRER_POLICY, "no-referrer"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; manifest-src 'self'; worker-src 'self'; connect-src 'self' ws: wss:; base-uri 'none'; frame-ancestors 'none'; form-action 'none'",
            ),
        ],
        page,
    ).into_response()
}

async fn session_status(State(app): State<App>, headers: HeaderMap) -> Response {
    no_store(
        app.auth
            .authorize_page(&headers)
            .err()
            .unwrap_or(StatusCode::NO_CONTENT),
    )
}

async fn renew_session(State(app): State<App>, headers: HeaderMap) -> Response {
    if !app.auth.uses_ntka() || single_header(&headers, header::ORIGIN.as_str()) != Some(&app.origin) {
        return no_store(StatusCode::FORBIDDEN);
    }
    if let Err(status) = app.auth.authorize_page(&headers) {
        return no_store(status);
    }
    let id = single_header(&headers, LEASE_HEADER)
        .and_then(|header| header.to_str().ok())
        .and_then(|id| Uuid::parse_str(id).ok());
    let leases = app.leases.lock().await;
    let renewed = id.and_then(|id| leases.get(&id)).is_some_and(|lease| {
        lease.send_if_modified(|deadline| {
            let now = tokio::time::Instant::now();
            if now >= *deadline {
                return false;
            }
            *deadline = now + WORKSPACE_SOCKET_LIFETIME;
            true
        })
    });
    no_store(if renewed { StatusCode::NO_CONTENT } else { StatusCode::NOT_FOUND })
}

async fn lease_expired(mut lease: watch::Receiver<tokio::time::Instant>) {
    loop {
        let deadline = *lease.borrow_and_update();
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => {
                if *lease.borrow() <= tokio::time::Instant::now() {
                    return;
                }
            }
            changed = lease.changed() => {
                if changed.is_err() {
                    return;
                }
            }
        }
    }
}

fn no_store(status: StatusCode) -> Response {
    (status, [(header::CACHE_CONTROL, "no-store")]).into_response()
}

fn asset(content_type: &'static str, body: impl IntoResponse) -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
}

async fn upgrade(State(app): State<App>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    let connection_log = kraken::communication_log::Context::default();
    if single_header(&headers, header::ORIGIN.as_str()) != Some(&app.origin) {
        connection_log.record("gateway_socket", "upgrade", "origin_rejected");
        return StatusCode::FORBIDDEN.into_response();
    }
    let Some(protocols) = single_header(&headers, header::SEC_WEBSOCKET_PROTOCOL.as_str())
        .and_then(|value| value.to_str().ok())
    else {
        connection_log.record("gateway_socket", "upgrade", "missing_protocol");
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let protocols: Vec<_> = protocols.split(',').map(str::trim).collect();
    let encoding = if protocols.contains(&PROTOBUF_PROTOCOL) {
        Encoding::Protobuf
    } else if protocols.contains(&PROTOCOL) {
        Encoding::Json
    } else {
        connection_log.record("gateway_socket", "upgrade", "unsupported_protocol");
        return StatusCode::BAD_REQUEST.into_response();
    };
    if let Err(status) = app.auth.authorize_socket(&headers, &protocols) {
        connection_log.record("gateway_socket", "upgrade", "authorization_rejected");
        return no_store(status);
    }
    let renewable = if app.auth.uses_ntka() && matches!(app.conversations, Conversations::Workspaces(_)) {
        let mut ids = protocols.iter().filter_map(|protocol| protocol.strip_prefix(LEASE_PROTOCOL_PREFIX));
        match ids.next() {
            Some(id) => match Uuid::parse_str(id) {
                Ok(id) if ids.next().is_none() => Some(id),
                _ => return no_store(StatusCode::BAD_REQUEST),
            },
            None => None,
        }
    } else {
        None
    };
    let actor = if app.audited {
        let Some(actor) = approval_actor(&headers) else {
            return no_store(StatusCode::FORBIDDEN);
        };
        Some(actor)
    } else {
        None
    };
    let Ok(connection) = app.connections.clone().try_acquire_owned() else {
        connection_log.record("gateway_socket", "upgrade", "busy");
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    ws.protocols([encoding.protocol()])
        .max_message_size(FRAME_LIMIT)
        .max_frame_size(FRAME_LIMIT)
        .on_upgrade(move |mut socket| async move {
            let _connection = connection;
            if let Some(id) = renewable {
                let (sender, receiver) = watch::channel(
                    tokio::time::Instant::now() + WORKSPACE_SOCKET_LIFETIME,
                );
                {
                    let mut leases = app.leases.lock().await;
                    let std::collections::hash_map::Entry::Vacant(entry) = leases.entry(id) else {
                        return;
                    };
                    entry.insert(sender);
                }
                tokio::select! {
                    _ = lease_expired(receiver) => {
                        connection_log.record("gateway_socket", "lease", "expired");
                        let _ = send(&mut socket, Message::Close(Some(axum::extract::ws::CloseFrame {
                            code: 4001, reason: "Session authorization expired".into(),
                        }))).await;
                    }
                    _ = serve_socket(&mut socket, app.clone(), actor, encoding) => {}
                }
                app.leases.lock().await.remove(&id);
            } else if app.auth.uses_ntka() {
                let lifetime = match &app.conversations {
                    Conversations::Development(_) => NTKA_SOCKET_LIFETIME,
                    Conversations::Workspaces(_) => WORKSPACE_SOCKET_LIFETIME,
                };
                let _ = tokio::time::timeout(lifetime, serve_socket(&mut socket, app, actor, encoding))
                    .await;
            } else {
                serve_socket(&mut socket, app, actor, encoding).await;
            }
        })
}

fn approval_actor(headers: &HeaderMap) -> Option<Actor> {
    let subject = single_header(headers, "x-kraken-subject")?
        .to_str()
        .ok()?
        .into();
    let ip = single_header(headers, "x-kraken-client-ip")?
        .to_str()
        .ok()?
        .parse()
        .ok()?;
    let user_agent = single_header(headers, header::USER_AGENT.as_str())
        .and_then(|value| value.to_str().ok())
        .filter(|value| value.len() <= 512)
        .map(str::to_owned);
    Some(Actor {
        subject,
        ip,
        client: Uuid::new_v4(),
        user_agent,
    })
}

async fn serve_socket(socket: &mut WebSocket, mut app: App, actor: Option<Actor>, encoding: Encoding) {
    let Conversations::Workspaces(workspaces) = &app.conversations else {
        return serve_admitted(socket, app, actor, encoding, None, None).await;
    };
    // Every authenticated workspace viewer must present its own random key before
    // receiving ANY owner data. A new key never inherits an existing approval.
    let Ok(Some(Ok(message))) = tokio::time::timeout(Duration::from_secs(8), socket.recv()).await else { return };
    let Some((request_id, command)) = encoding.decode(message) else { return };
    let Ok(Command::IdentifyFrontend { identity }) = command else {
        send_command_reply(socket, encoding, request_id, Err((ErrorCode::DevicePending, "Identify and approve this device first."))).await;
        return;
    };
    let Ok(grant) = kraken::device_access::Grant::hosted(&workspaces.devices, &identity) else {
        send_command_reply(socket, encoding, request_id, Err((ErrorCode::InvalidRequest, "Invalid device identity."))).await;
        return;
    };
    if !grant.valid() {
        let (code, message) = if grant.revoked() {
            (ErrorCode::DeviceRevoked, "This device was disconnected by the owner.".to_owned())
        } else {
            let Ok(id) = identity.key.id() else { return };
            (ErrorCode::DevicePending, format!("Approve this device on the gateway. Device ID {}", &id[..32]))
        };
        let frame = ServerFrame::Error { version: Version::V1, request_id, code, message };
        send(socket, encoding.encode(&frame)).await;
        return;
    }
    if !send_command_reply(socket, encoding, request_id, Ok((Reply::Accepted, Vec::new()))).await { return; }
    if let Some(push) = app.push.as_mut() {
        push.bind_device(&grant);
    }
    let frontend = Some(identity.for_workspace_owner());
    // A command or notification can notice revocation before the periodic
    // grant check. Both exits must tell the viewer to stop reconnecting.
    let lost_access = tokio::select! {
        biased;
        _ = grant.disconnected() => true,
        _ = serve_admitted(socket, app, actor, encoding, frontend, Some(&grant)) => !grant.valid(),
    };
    if lost_access {
        let _ = send(socket, Message::Close(Some(axum::extract::ws::CloseFrame {
            code: 4003, reason: "Device access revoked".into(),
        }))).await;
    }
}

async fn serve_admitted(
    socket: &mut WebSocket, app: App, actor: Option<Actor>, encoding: Encoding,
    mut frontend: Option<kraken::chat_control::Identity>, grant: Option<&kraken::device_access::Grant>,
) {
    let connection_log = kraken::communication_log::Context::default();
    let mut subscription: Option<Subscription> = None;
    let revoked = || grant.is_some_and(|entry| !entry.valid());
    let mut queue = VecDeque::new();
    let mut ordinary = None;
    let mut stop_scope = None;
    let mut stops = tokio::task::JoinSet::new();
    let mut installation_checks = tokio::task::JoinSet::new();
    let mut heartbeat = tokio::time::interval(Duration::from_secs(15));
    heartbeat.tick().await;
    let mut awaiting_pong = false;
    loop {
        if revoked() { break; }
        if ordinary.is_none() && let Some((request_id, command)) = queue.pop_front() {
            if let Command::IdentifyFrontend { identity } = command {
                let result = if frontend.is_none() && identity.frontend().is_ok() {
                    frontend = Some(identity);
                    Ok((Reply::Accepted, Vec::new()))
                } else {
                    Err((ErrorCode::InvalidRequest, "This connection already has a frontend identity or the identity is invalid."))
                };
                if !send_command_reply(socket, encoding, request_id, result).await { break; }
                continue;
            }
            // OpenChat owns the live receiver until its snapshot or replay has been sent.
            let scope = subscription.as_ref().map(Subscription::command_scope);
            let command_subscription = if matches!(command, Command::OpenChat { .. }) {
                stop_scope = scope;
                subscription.take()
            } else {
                scope
            };
            ordinary = Some(Box::pin(socket_command(app.clone(), actor.clone(), frontend.clone(), request_id, command, command_subscription)));
        }
        tokio::select! {
            incoming = socket.recv() => {
                if revoked() { break; }
                match incoming {
                    Some(Ok(message @ (Message::Text(_) | Message::Binary(_)))) => {
                        let Some((request_id, command)) = encoding.decode(message) else {
                            connection_log.record("gateway_socket", "read_request", "invalid_data");
                            let _ = socket.send(Message::Close(Some(axum::extract::ws::CloseFrame {
                                code: 1002, reason: "Expected a Kraken v1 request".into(),
                            }))).await;
                            break;
                        };
                        let result = match command {
                            Ok(Command::OperationWindow) => Ok((Reply::OperationWindow {
                                window: app.operations.window(),
                            }, Vec::new())),
                            Ok(command @ Command::DescribeInstallation) => {
                                if installation_checks.is_empty() {
                                    installation_checks.spawn(socket_command(
                                        app.clone(), actor.clone(), None, request_id, command, None,
                                    ));
                                    continue;
                                }
                                Err((ErrorCode::Unavailable, "An installation check is already pending."))
                            }
                            Ok(command) if is_stop(&command) => {
                                if stops.len() < CONCURRENT_STOPS {
                                    let scope = subscription.as_ref().or(stop_scope.as_ref()).map(Subscription::command_scope);
                                    stops.spawn(socket_command(app.clone(), actor.clone(), frontend.clone(), request_id, command, scope));
                                    continue;
                                }
                                Err((ErrorCode::Unavailable, "The owner is still confirming Stop."))
                            }
                            Ok(command) if queue.len() < SOCKET_QUEUE_LIMIT => {
                                queue.push_back((request_id, command));
                                continue;
                            }
                            Ok(_) => Err((ErrorCode::Unavailable, "The connection has too many pending requests.")),
                            Err(error) => Err(error),
                        };
                        if !send_command_reply(socket, encoding, request_id, result).await { break; }
                    }
                    Some(Ok(Message::Pong(_))) => awaiting_pong = false,
                    Some(Ok(Message::Ping(_))) => {}
                    Some(Ok(Message::Close(close))) => {
                        if close.is_some_and(|frame| !matches!(frame.code, 1000 | 1001)) {
                            connection_log.record("gateway_socket", "read", "peer_closed_with_error");
                        } else if ordinary.is_some() || !queue.is_empty() || !stops.is_empty() {
                            connection_log.record("gateway_socket", "read", "peer_closed_with_pending_requests");
                        }
                        break;
                    }
                    Some(Err(_)) | None => {
                        connection_log.record("gateway_socket", "read", "disconnected");
                        break;
                    }
                }
            }
            (request_id, result, next_subscription) = async { ordinary.as_mut().unwrap().await }, if ordinary.is_some() => {
                if revoked() { break; }
                ordinary = None;
                stop_scope = None;
                if let Some(next_subscription) = next_subscription {
                    subscription = Some(next_subscription);
                }
                if !send_command_reply(socket, encoding, request_id, result).await { break; }
            }
            Some(result) = stops.join_next(), if !stops.is_empty() => {
                if revoked() { break; }
                let Ok((request_id, result, _)) = result else {
                    connection_log.record("gateway_socket", "stop_worker", "worker_failed");
                    break;
                };
                if !send_command_reply(socket, encoding, request_id, result).await { break; }
            }
            Some(result) = installation_checks.join_next(), if !installation_checks.is_empty() => {
                if revoked() { break; }
                let Ok((request_id, result, _)) = result else { break; };
                if !send_command_reply(socket, encoding, request_id, result).await { break; }
            }
            event = Subscription::receive(&mut subscription) => {
                if revoked() { break; }
                let message = match event {
                    Some(LiveUpdate::Chat(event)) => encoding.encode(&event.frame),
                    Some(LiveUpdate::SnapshotRequired) if matches!(encoding, Encoding::Json) => {
                        connection_log.record("gateway_socket", "subscription", "snapshot_required");
                        let Some(previous) = subscription.take() else { break; };
                        Message::Text(serde_json::json!({
                            "version": 1,
                            "type": "snapshot_required",
                            "chat_id": previous.chat_id,
                        }).to_string().into())
                    }
                    Some(LiveUpdate::SnapshotRequired) => {
                        connection_log.record("gateway_socket", "subscription", "snapshot_required");
                        break;
                    }
                    Some(LiveUpdate::StorageUnavailable) => {
                        connection_log.record("gateway_socket", "subscription", "storage_unavailable");
                        break;
                    }
                    None => break,
                };
                if !send(socket, message).await { break; }
            }
            _ = heartbeat.tick() => {
                if awaiting_pong {
                    connection_log.record("gateway_socket", "heartbeat", "timeout");
                    break;
                }
                if !send(socket, Message::Ping(Default::default())).await { break; }
                awaiting_pong = true;
            }
        }
    }
}

fn is_stop(command: &Command) -> bool {
    match command {
        Command::Stop { .. } => true,
        Command::ExecuteOnce { command, .. } => matches!(command.as_ref(), Command::Stop { .. }),
        _ => false,
    }
}

async fn socket_command(
    app: App,
    actor: Option<Actor>,
    frontend: Option<kraken::chat_control::Identity>,
    request_id: String,
    command: Command,
    mut subscription: Option<Subscription>,
) -> (String, CommandResult, Option<Subscription>) {
    let opens_chat = matches!(&command, Command::OpenChat { .. });
    let result = match command {
        Command::ExecuteOnce { window, operation_id, command } => {
            app.operations.execute(&app, &window, &operation_id, *command, subscription.as_ref(), actor.as_ref(), frontend.as_ref())
                .await.inspect_err(|(code, _)| {
                    kraken::communication_log::Context::new("gateway_operation", Some(&operation_id))
                        .record("gateway_socket", "operation_receipt", communication_reason(*code));
                })
        }
        command => app.command(command, &request_id, &mut subscription, actor.as_ref(), frontend.as_ref()).await,
    };
    (request_id, result, subscription.filter(|_| opens_chat))
}

async fn send_command_reply(
    socket: &mut WebSocket, encoding: Encoding, request_id: String, response: CommandResult,
) -> bool {
    let (frame, replay) = match response {
        Ok((result, replay)) => (ServerFrame::Reply { version: Version::V1, request_id, result }, replay),
        Err((code, message)) => {
            kraken::communication_log::Context::new("gateway_request", Some(&request_id))
                .record("gateway_socket", "reply", communication_reason(code));
            (ServerFrame::Error { version: Version::V1, request_id, code, message: message.into() }, Vec::new())
        }
    };
    if !send(socket, encoding.encode(&frame)).await { return false; }
    for publication in replay {
        if !send(socket, encoding.encode(&publication.frame)).await { return false; }
    }
    true
}

fn communication_reason(code: ErrorCode) -> &'static str {
    match code {
        ErrorCode::InvalidRequest => "invalid_request",
        ErrorCode::NotFound => "not_found",
        ErrorCode::Conflict => "conflict",
        ErrorCode::Unsupported => "unsupported",
        ErrorCode::Unavailable => "unavailable",
        ErrorCode::OutcomeUnknown => "outcome_unknown",
        ErrorCode::DevicePending => "device_pending",
        ErrorCode::DeviceRevoked => "device_revoked",
        ErrorCode::Internal => "internal_error",
    }
}

async fn send(socket: &mut WebSocket, frame: Message) -> bool {
    let reason = match tokio::time::timeout(Duration::from_secs(5), socket.send(frame)).await {
        Ok(Ok(())) => return true,
        Ok(Err(_)) => "write_failed",
        Err(_) => "timeout",
    };
    kraken::communication_log::Context::default().record("gateway_socket", "write", reason);
    false
}

type CommandError = (ErrorCode, &'static str);
type CommandResult = Result<(Reply, Vec<Publication>), CommandError>;
const CHAT_NOT_FOUND: CommandError = (ErrorCode::NotFound, "Workspace or chat not found");
const STORAGE_UNAVAILABLE: CommandError = (
    ErrorCode::Unavailable,
    "Mac chat storage is unavailable. Its saved history needs to be reloaded on the Mac.",
);
const HISTORY_UNAVAILABLE: CommandError =
    (ErrorCode::Unavailable, "The saved Mac chat is unavailable.");
const NATIVE_CHAT_READ_ONLY: CommandError = (
    ErrorCode::Unavailable,
    "The Kraken desktop engine is not available for this chat.",
);
const MODEL_UNAVAILABLE: CommandError = (
    ErrorCode::InvalidRequest,
    "The selected model or effort is unavailable. Choose a model offered by this Mac.",
);

impl App {
    async fn command(
        &self,
        command: Command,
        request_id: &str,
        subscription: &mut Option<Subscription>,
        actor: Option<&Actor>,
        frontend: Option<&kraken::chat_control::Identity>,
    ) -> CommandResult {
        let command = match command {
            Command::DescribeInstallation => {
                let installation = self.installation.as_ref()
                    .ok_or((ErrorCode::Unavailable, "This route has no installation identity"))?;
                let online = match &self.conversations {
                    Conversations::Development(_) => true,
                    Conversations::Workspaces(workspaces) => workspaces.desktop.hello().await.is_ok(),
                };
                return Ok((Reply::Installation {
                    installation_id: installation.id.to_string(),
                    name: installation.name.clone(),
                    online,
                }, Vec::new()));
            }
            Command::PushSettings { endpoint } => {
                let subscribed = match (&self.push, endpoint) {
                    (Some(push), Some(endpoint)) => push.subscribed(&endpoint).map_err(push_error)?,
                    _ => false,
                };
                return Ok((Reply::PushSettings {
                    public_key: self.push.as_ref().map(|push| push.public_key.clone()),
                    subscribed,
                }, Vec::new()));
            }
            Command::SubscribePush { subscription } => {
                let push = self.push.clone().ok_or(PUSH_UNAVAILABLE)?;
                tokio::task::spawn_blocking(move || push.subscribe(subscription))
                    .await.map_err(|_| PUSH_UNAVAILABLE)?.map_err(push_error)?;
                return Ok((Reply::Accepted, Vec::new()));
            }
            Command::UnsubscribePush { endpoint } => {
                let push = self.push.clone().ok_or(PUSH_UNAVAILABLE)?;
                tokio::task::spawn_blocking(move || push.unsubscribe(&endpoint))
                    .await.map_err(|_| PUSH_UNAVAILABLE)?.map_err(push_error)?;
                return Ok((Reply::Accepted, Vec::new()));
            }
            command => command,
        };
        match &self.conversations {
            Conversations::Development(room) => room.command(command, subscription, actor).await,
            Conversations::Workspaces(workspaces) => {
                // A socket can expire during a disk commit. Let Kraken reconcile its
                // in-memory state after the viewer disconnects.
                let workspaces = Arc::clone(workspaces);
                let request_id = request_id.to_owned();
                let mut next_subscription = subscription.take();
                let frontend = frontend.cloned();
                let actor = actor.cloned();
                let (result, next_subscription) = tokio::spawn(async move {
                    let result = desktop_client::FRONTEND.scope(frontend, workspaces
                        .command(command, &request_id, &mut next_subscription, actor.as_ref())).await;
                    (result, next_subscription)
                })
                .await
                .map_err(|_| (ErrorCode::Internal, "The Mac workspace command failed"))?;
                *subscription = next_subscription;
                result
            }
        }
    }
}

const PUSH_UNAVAILABLE: CommandError = (ErrorCode::Unavailable, "Phone notifications are unavailable");

fn push_error(error: io::Error) -> CommandError {
    if error.kind() == io::ErrorKind::InvalidInput {
        (ErrorCode::InvalidRequest, "This browser's push subscription is invalid or unsupported")
    } else {
        PUSH_UNAVAILABLE
    }
}

impl ChatRoom {
    fn new(state: SharedChat) -> Self {
        let (events, _) = broadcast::channel(REPLAY_LIMIT);
        Self {
            state: Mutex::new(state),
            events,
        }
    }

    fn open(
        &self,
        state: &SharedChat,
        after: Option<&Position>,
        subscription: &mut Option<Subscription>,
        bounded: bool,
    ) -> CommandResult {
        let through = state.sequence.position().clone();
        let (sync, replay) = state.open(after, &through, bounded);
        *subscription = Some(Subscription {
            chat_id: state.chat.chat_id.clone(),
            receiver: self.events.subscribe(),
            through: through.clone(),
            skills: Arc::new(SkillSession::default()),
            uploads: Arc::default(),
        });
        Ok((
            Reply::Opened {
                chat_id: state.chat.chat_id.clone(),
                through,
                sync,
            },
            replay,
        ))
    }

    async fn command(
        self: &Arc<Self>,
        command: Command,
        subscription: &mut Option<Subscription>,
        actor: Option<&Actor>,
    ) -> CommandResult {
        let mut state = self.state.lock().await;
        let result = match command {
            Command::ListProjects => Reply::Projects {
                projects: vec![Project {
                    project_id: PROJECT_ID.into(),
                    title: if state.connection_check {
                        "Laptop Kraken"
                    } else {
                        "Kraken development"
                    }
                    .into(),
                }],
            },
            Command::ListChats {
                project_id,
                cursor: None,
            } if project_id == PROJECT_ID => Reply::Chats {
                chats: vec![state.chat.clone()],
                next_cursor: None,
            },
            Command::OpenChat { chat_id, after } if chat_id == CHAT_ID => {
                return self.open(&state, after.as_ref(), subscription, false);
            }
            Command::Send { chat_id, text, attachments } if chat_id == CHAT_ID && attachments.is_empty() => {
                if state.connection_check {
                    return Err((ErrorCode::Unsupported, "This route is a connection check"));
                }
                if text.trim().is_empty() || text.len() > MESSAGE_LIMIT {
                    return Err((ErrorCode::InvalidRequest, "Enter a message of up to 8 KiB"));
                }
                if state
                    .turn
                    .as_ref()
                    .is_some_and(|turn| turn.status == TurnStatus::Running)
                {
                    return Err((ErrorCode::Conflict, "A turn is already running"));
                }
                let turn_id = Uuid::new_v4().to_string();
                if let Some(engine) = &mut state.engine {
                    let updates = engine.send(turn_id.clone(), text)?;
                    for update in updates {
                        state.record(&self.events, update);
                    }
                } else {
                    state.set_turn(&self.events, &turn_id, TurnStatus::Running);
                    state.add_item(&self.events, &turn_id, ItemKind::User, text);
                    state.add_item(&self.events, &turn_id, ItemKind::Assistant, String::new());
                    tokio::spawn(Arc::clone(self).complete_turn(turn_id.clone()));
                }
                Reply::TurnAccepted { turn_id }
            }
            Command::Stop { chat_id, turn_id } if chat_id == CHAT_ID => {
                if !state.is_running(&turn_id) {
                    return Err((ErrorCode::Conflict, "The turn is no longer running"));
                }
                if let Some(engine) = &mut state.engine {
                    engine.stop(&turn_id)?;
                } else {
                    state.set_turn(&self.events, &turn_id, TurnStatus::Stopped);
                }
                Reply::Accepted
            }
            Command::AnswerApproval {
                chat_id,
                approval_id,
                decision,
            } if chat_id == CHAT_ID => {
                if subscription.is_none() {
                    return Err((
                        ErrorCode::Conflict,
                        "Open the chat before answering an approval",
                    ));
                }
                let state = &mut *state;
                let (Some(engine), Some(audit), Some(actor)) =
                    (&mut state.engine, &mut state.audit, actor)
                else {
                    return Err((ErrorCode::Unsupported, "Remote approvals are unavailable"));
                };
                let update =
                    engine.answer_approval(&approval_id, decision, |approval, value| {
                        audit.record(actor, &chat_id, approval, value)
                    })?;
                let expired = matches!(update, ChatUpdate::ApprovalResolved {
                    resolution: ApprovalResolution::Expired,
                    ..
                });
                state.record(&self.events, update);
                if expired {
                    return Err((ErrorCode::OutcomeUnknown, "The Mac could not confirm this approval"));
                }
                Reply::Accepted
            }
            Command::ListChats { .. }
            | Command::OpenChat { .. }
            | Command::Send { .. }
            | Command::Stop { .. }
            | Command::AnswerApproval { .. } => {
                return Err((ErrorCode::NotFound, "Project, chat, or page not found"));
            }
            _ => {
                return Err((
                    ErrorCode::Unsupported,
                    "This operation is unavailable in the development server",
                ));
            }
        };
        Ok((result, Vec::new()))
    }

    async fn pump_engine(self: Arc<Self>) {
        let mut interval = tokio::time::interval(Duration::from_millis(25));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            interval.tick().await;
            let mut state = self.state.lock().await;
            for _ in 0..16 {
                let Some(engine) = state.engine.as_mut() else {
                    return;
                };
                match engine.try_update() {
                    Ok(update) => state.record(&self.events, update),
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return,
                }
            }
        }
    }

    async fn complete_turn(self: Arc<Self>, turn_id: String) {
        for text in [
            "This reply is generated on the backend. ",
            "All clients on this chat receive the same ordered updates.",
        ] {
            tokio::time::sleep(Duration::from_millis(650)).await;
            let mut state = self.state.lock().await;
            if !state.is_running(&turn_id) {
                return;
            }
            let item_id = state
                .items
                .back()
                .expect("a running fixture turn has an assistant item")
                .item_id
                .clone();
            state.record(
                &self.events,
                ChatUpdate::TextDelta {
                    item_id,
                    append: text.into(),
                },
            );
        }
        let mut state = self.state.lock().await;
        if state.is_running(&turn_id) {
            state.set_turn(&self.events, &turn_id, TurnStatus::Completed);
        }
    }
}

impl WorkspaceChats {
    async fn open(
        catalog: &Path,
        state: &Path,
        claude_cli: Option<PathBuf>,
        codex_cli: Option<PathBuf>,
        private_push: Option<mpsc::Sender<()>>,
        push: Option<Push>,
        native_audit: Option<AuditLog>,
    ) -> io::Result<Self> {
        let store = Arc::new(WorkspaceStore::open(catalog, state)?);
        let devices = state.join("devices");
        kraken::device_access::prepare(&devices)?;
        let chat_moves = chat_moves::ChatMoves::new()?;
        let native_history = store
            .entries()
            .iter()
            .any(|entry| entry.history_folder().is_some() && entry.linked_owner.is_none())
            .then(|| {
                let home = if env::var_os("KRAKEN_SYNC_NATIVE_HISTORY_HOME").is_some() {
                    configured_path("KRAKEN_SYNC_NATIVE_HISTORY_HOME")?
                } else {
                    configured_path("HOME")?
                };
                NativeHistory::new(&home).map(Arc::new)
            })
            .transpose()?;
        let desktop = Arc::new(DesktopClient::new(match env::var_os("KRAKEN_DESKTOP_BRIDGE_SOCKET") {
            Some(socket) => PathBuf::from(socket),
            None => configured_path("HOME")?
                .join("Library/Application Support/Kraken Phone Host/desktop-engine.sock"),
        })?);
        let providers = RemoteProviders::start(claude_cli, codex_cli).await;
        let mut chats = HashMap::new();
        let mut native_creations = HashMap::new();
        let mut linked_desktops = HashMap::new();
        for entry in store.entries() {
            if let Some(workspace) = entry.history_folder() {
                let project_id = &entry.project.project_id;
                let rows = store.restore_native_creations(project_id)?;
                native_creations.insert(project_id.clone(), Mutex::new(rows));
                if let Some(owner) = &entry.linked_owner {
                    linked_desktops.insert(
                        project_id.clone(), Arc::new(DesktopClient::linked(workspace.to_owned(), owner.clone())),
                    );
                    continue;
                }
            }
            let mut snapshot = store.restore_chat(&entry.chat.chat_id)?;
            if let Some(turn) = snapshot
                .turn
                .as_mut()
                .filter(|turn| turn.status == TurnStatus::Running)
            {
                turn.status = TurnStatus::Failed;
                turn.message = Some("The Mac restarted before this reply was saved.".into());
                store.save_chat(&entry.chat.chat_id, &snapshot)?;
            }
            let mut state = SharedChat::new(entry.chat.clone(), snapshot);
            state.private_push.clone_from(&private_push);
            state.push.clone_from(&push);
            state.model = store
                .restore_model(&entry.chat.chat_id)?
                .or_else(|| providers.default_selection());
            state.chat.read_only = providers.models().is_empty();
            let room = ChatRoom::new(state);
            chats.insert(entry.chat.chat_id.clone(), Arc::new(room));
        }
        Ok(Self {
            devices,
            store,
            providers,
            chats,
            native_history,
            native_audit: native_audit.map(|audit| Arc::new(std::sync::Mutex::new(audit))),
            desktop,
            linked_desktops,
            chat_moves,
            native_rooms: Mutex::new(HashMap::new()),
            native_creations,
            private_push,
            push,
        })
    }

    fn desktop_for(&self, project_id: &str) -> Arc<DesktopClient> {
        Arc::clone(self.linked_desktops.get(project_id).unwrap_or(&self.desktop))
    }

    async fn command(
        self: &Arc<Self>,
        command: Command,
        request_id: &str,
        subscription: &mut Option<Subscription>,
        actor: Option<&Actor>,
    ) -> CommandResult {
        let result = match command {
            Command::ListProjects => Reply::Projects {
                projects: self
                    .store
                    .entries()
                    .iter()
                    .map(|entry| Project {
                        project_id: entry.project.project_id.clone(),
                        title: entry.project.title.clone(),
                    })
                    .collect(),
            },
            Command::ListChats { project_id, cursor } => {
                self.list_chats(project_id, cursor).await?
            }
            Command::ListProjectModels { project_id } => {
                self.list_project_models(&project_id).await?
            }
            Command::ChatControl { chat_id, change } => {
                self.require_native_control()?;
                let room = self.subscribed_native(&chat_id, subscription).await?;
                let engine = room.desktop.hello().await.map_err(desktop_error)?;
                let name = desktop_client::FRONTEND.try_with(|slot| slot.as_ref().map(|identity| identity.name.clone()))
                    .ok().flatten().ok_or(FRONTEND_ID_REQUIRED)?;
                let status = room.desktop.control(&engine, &room.target, &name, change).await.map_err(desktop_error)?;
                Reply::ChatControl { status }
            }
            Command::CreateChat { project_id, vendor } => {
                self.require_native_control()?;
                self.create_native_chat(&project_id, vendor, request_id)
                    .await?
            }
            Command::ListChatHistory { chat_id, before } => {
                let native = self.subscribed_native(&chat_id, subscription).await?;
                self.chat_history(&native, before).await?
            }
            Command::OpenChat { chat_id, after } => {
                if let Some(room) = self.chats.get(&chat_id) {
                    let state = room.state.lock().await;
                    state.check_storage()?;
                    return room.open(&state, after.as_ref(), subscription, true);
                }
                return self
                    .open_native_chat(chat_id, after.as_ref(), subscription)
                    .await;
            }
            Command::ListChatMoveTargets { chat_id } => {
                self.require_native_control()?;
                let room = self.subscribed_native(&chat_id, subscription).await?;
                self.chat_move_targets(&room).await?
            }
            Command::ReviewChatMove { chat_id, destination_project_id } => {
                self.require_native_control()?;
                let room = self.subscribed_native(&chat_id, subscription).await?;
                self.review_chat_move(&room, &destination_project_id).await?
            }
            Command::ConfirmChatMove { chat_id, review_id } => {
                self.require_native_control()?;
                let room = self.subscribed_native(&chat_id, subscription).await?;
                self.confirm_chat_move(room, review_id).await?
            }
            Command::CancelChatMove { chat_id, review_id } => {
                self.require_native_control()?;
                let room = self.subscribed_native(&chat_id, subscription).await?;
                self.cancel_chat_move(&room, &review_id).await?
            }
            Command::BeginAttachments { chat_id } => {
                self.require_native_control()?;
                self.begin_phone_attachments(&chat_id, subscription).await?
            }
            Command::UploadAttachment { chat_id, id, name, size, offset, data } => {
                self.require_native_control()?;
                self.upload_phone_attachment(
                    &chat_id, phone_attachments::Chunk { id, name, size, offset, data }, subscription
                ).await?
            }
            Command::Send { chat_id, text, attachments } if chat_id.starts_with(NATIVE_CHAT_PREFIX) => {
                let room = self.subscribed_native(&chat_id, subscription).await?;
                let attachments = phone_attachments::paths(subscription, attachments).await?;
                self.submit_native(&room, request_id, text, &attachments, None).await?
            }
            Command::ReviewNativeSkills { chat_id, text, action, attachments } => {
                self.require_native_control()?;
                let attachments = phone_attachments::paths(subscription, attachments).await?;
                self.review_phone_skills(&chat_id, text, action, attachments, subscription).await?
            }
            Command::SubmitReviewedSkills { chat_id, challenge, text, answers, attachments } => {
                self.require_native_control()?;
                let attachments = phone_attachments::paths(subscription, attachments).await?;
                self.submit_phone_skills(&chat_id, request_id, &challenge, text, answers, &attachments, subscription).await?
            }
            Command::CancelSkillReview { chat_id, challenge } => {
                self.subscribed_native(&chat_id, subscription).await?;
                subscription.as_ref().ok_or(native_skill_review::REVIEW_EXPIRED)?.skills.cancel(&challenge).await;
                Reply::Accepted
            }
            Command::Stop { chat_id, turn_id } if chat_id.starts_with(NATIVE_CHAT_PREFIX) => {
                let room = self.subscribed_native(&chat_id, subscription).await?;
                self.stop_native(&room, &turn_id).await?
            }
            Command::Queue { chat_id, text, attachments } if chat_id.starts_with(NATIVE_CHAT_PREFIX) => {
                let room = self.subscribed_native(&chat_id, subscription).await?;
                let attachments = phone_attachments::paths(subscription, attachments).await?;
                self.followup_native(&room, request_id, None, text, &attachments, FollowupMode::Queue, None)
                    .await?
            }
            Command::Steer {
                chat_id,
                turn_id,
                text,
                attachments,
            } if chat_id.starts_with(NATIVE_CHAT_PREFIX) => {
                let room = self.subscribed_native(&chat_id, subscription).await?;
                let attachments = phone_attachments::paths(subscription, attachments).await?;
                self.followup_native(&room, request_id, Some(&turn_id), text, &attachments, FollowupMode::Steer, None)
                    .await?
            }
            Command::AnswerNativeInteraction {
                chat_id,
                request,
                interaction_id,
                decision,
            } if chat_id.starts_with(NATIVE_CHAT_PREFIX) => {
                let room = self.subscribed_native(&chat_id, subscription).await?;
                self.resolve_native(&room, request, &interaction_id, decision, actor).await?
            }
            Command::ListModels { chat_id } if chat_id.starts_with(NATIVE_CHAT_PREFIX) => {
                let room = self.subscribed_native(&chat_id, subscription).await?;
                let (_, models, incomplete) = self.native_models(&room).await?;
                Reply::Models { models, incomplete }
            }
            Command::ReadGoal { chat_id } => {
                let room = self.subscribed_native(&chat_id, subscription).await?;
                self.native_goal(&room, None).await?
            }
            Command::ChangeGoal { chat_id, change } => {
                self.require_native_control()?;
                let room = self.subscribed_native(&chat_id, subscription).await?;
                self.native_goal(&room, Some(change)).await?
            }
            Command::ChangeModel { chat_id, model } if chat_id.starts_with(NATIVE_CHAT_PREFIX) => {
                let room = self.subscribed_native(&chat_id, subscription).await?;
                let engine = room.desktop.hello().await.map_err(desktop_error)?;
                room.desktop.check_control(&engine, &room.target).await.map_err(desktop_error)?;
                self.change_native_model(&room, model).await?
            }
            Command::Send { chat_id, text, attachments } if attachments.is_empty() => self.send(&chat_id, text).await?,
            Command::Stop { chat_id, turn_id } => self.stop(&chat_id, turn_id).await?,
            Command::ListModels { chat_id } => {
                let room = self.chats.get(&chat_id).ok_or(CHAT_NOT_FOUND)?;
                room.state.lock().await.check_storage()?;
                Reply::Models {
                    models: self.providers.models().to_vec(),
                    incomplete: false,
                }
            }
            Command::ChangeModel { chat_id, model } => self.change_model(chat_id, model).await?,
            _ => {
                return Err((
                    ErrorCode::Unsupported,
                    "This operation is unavailable in Mac text chat",
                ));
            }
        };
        Ok((result, Vec::new()))
    }

    async fn change_model(
        &self,
        chat_id: String,
        model: ModelSelection,
    ) -> Result<Reply, CommandError> {
        let room = self.chats.get(&chat_id).ok_or(CHAT_NOT_FOUND)?;
        let mut state = room.state.lock().await;
        state.check_storage()?;
        if !self.providers.accepts(&model) {
            return Err(MODEL_UNAVAILABLE);
        }
        if state.model.as_ref() == Some(&model) {
            return Ok(Reply::Accepted);
        }
        let store = Arc::clone(&self.store);
        let saved = tokio::task::spawn_blocking(move || {
            store.save_model(&chat_id, &model)?;
            Ok::<_, io::Error>(model)
        })
        .await;
        match saved {
            Ok(Ok(model)) => {
                state.model = Some(model.clone());
                state.publish(&room.events, ChatUpdate::ModelChanged { model });
                Ok(Reply::Accepted)
            }
            _ => {
                eprintln!("Mac workspace model selection could not be saved");
                Err(state.storage_unavailable(&room.events))
            }
        }
    }

    async fn list_project_models(&self, project_id: &str) -> Result<Reply, CommandError> {
        let workspace = self
            .store
            .project(project_id)
            .and_then(|entry| entry.history_folder())
            .ok_or(CHAT_NOT_FOUND)?;
        let desktop = self.desktop_for(project_id);
        let engine = desktop.hello().await.map_err(desktop_error)?;
        let (codex, claude) = tokio::join!(
            desktop
                .models_for_provider(&engine, workspace, ChatVendor::OpenAi),
            desktop
                .models_for_provider(&engine, workspace, ChatVendor::Anthropic),
        );
        let (codex, codex_incomplete) = codex.unwrap_or_default();
        let (claude, claude_incomplete) = claude.unwrap_or_default();
        let incomplete = codex_incomplete || claude_incomplete;
        let mut models = native_model_choices("openai/", codex);
        models.extend(native_model_choices("anthropic/", claude));
        if models.is_empty() && !incomplete {
            return Err(MODEL_UNAVAILABLE);
        }
        Ok(Reply::Models { models, incomplete })
    }

    async fn create_native_chat(
        &self,
        project_id: &str,
        vendor: ChatVendor,
        request_id: &str,
    ) -> Result<Reply, CommandError> {
        const PENDING: CommandError = (
            ErrorCode::Unavailable,
            "The Mac has not confirmed this chat yet. Check the chat list before trying again.",
        );
        let workspace = self
            .store
            .project(project_id)
            .and_then(|entry| entry.history_folder())
            .ok_or(CHAT_NOT_FOUND)?;
        let creations = self
            .native_creations
            .get(project_id)
            .ok_or(CHAT_NOT_FOUND)?;
        let desktop = self.desktop_for(project_id);
        let id = submission_id(&format!("create:{project_id}"), request_id);
        let engine = {
            let mut rows = creations.lock().await;
            if let Some(row) = rows.iter().find(|row| row.request_id == id) {
                if row.vendor != vendor {
                    return Err((
                        ErrorCode::Conflict,
                        "This request already chose a different provider.",
                    ));
                }
                if let Some(thread) = row.thread.as_deref() {
                    let (chat, _) = created_chat(project_id, workspace, vendor, thread)
                        .ok_or(HISTORY_UNAVAILABLE)?;
                    return Ok(Reply::ChatCreated {
                        chat_id: chat.chat_id,
                    });
                }
                row.engine.clone()
            } else {
                let engine = desktop.hello().await.map_err(desktop_error)?;
                let mut staged = rows.clone();
                if staged.len() == MAX_NATIVE_CREATIONS {
                    staged.pop_front();
                }
                staged.push_back(NativeCreation {
                    request_id: id.clone(),
                    engine: engine.clone(),
                    vendor,
                    thread: None,
                });
                self.save_creations(project_id, staged, &mut rows).await?;
                engine
            }
        };

        // Request retries carry the persisted receipt back to the same desktop
        // epoch. A replaced engine never starts another chat for that receipt.
        let created = tokio::time::timeout(NATIVE_CREATE_TIMEOUT, async {
            let mut result = desktop.create(&engine, &id, workspace, vendor).await;
            loop {
                match result {
                    Ok(CreationReceipt::Created(thread)) => return Ok(thread),
                    Ok(CreationReceipt::Pending) | Err(DesktopFailure::Transport) => {}
                    Err(error) => return Err(error),
                }
                tokio::time::sleep(Duration::from_millis(120)).await;
                result = desktop.creation_receipt(&engine, &id).await;
            }
        })
        .await
        .map_err(|_| PENDING)?
        .map_err(|error| match error {
            DesktopFailure::UnknownRequest | DesktopFailure::EngineChanged => PENDING,
            error => desktop_error(error),
        })?;
        let (chat, _) =
            created_chat(project_id, workspace, vendor, &created).ok_or(HISTORY_UNAVAILABLE)?;
        let mut rows = creations.lock().await;
        let mut committed = rows.clone();
        let row = committed
            .iter_mut()
            .find(|row| row.request_id == id)
            .ok_or(PENDING)?;
        if let Some(previous) = row.thread.as_deref() {
            if previous != created {
                return Err(PENDING);
            }
        } else {
            row.thread = Some(created);
            self.save_creations(project_id, committed, &mut rows)
                .await?;
        }
        Ok(Reply::ChatCreated {
            chat_id: chat.chat_id,
        })
    }

    async fn save_creations(
        &self,
        project_id: &str,
        rows: VecDeque<NativeCreation>,
        live: &mut VecDeque<NativeCreation>,
    ) -> Result<(), CommandError> {
        let store = Arc::clone(&self.store);
        let project_id = project_id.to_owned();
        *live = tokio::task::spawn_blocking(move || {
            store.save_native_creations(&project_id, &rows)?;
            Ok::<_, io::Error>(rows)
        })
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or(STORAGE_UNAVAILABLE)?;
        Ok(())
    }

    async fn chat_history(
        &self,
        native: &NativeRoom,
        before: Option<String>,
    ) -> Result<Reply, CommandError> {
        if native.desktop.is_linked() {
            let engine = native.desktop.hello().await.map_err(desktop_error)?;
            let (items, next_cursor) = linked_history::history(
                &native.desktop, &engine, &native.target, &native.scope.chat_id, before.as_deref(), false,
            ).await?;
            return Ok(Reply::ChatHistory { items, next_cursor });
        }
        let source = Arc::clone(&native.source);
        let (items, next_cursor) = tokio::task::spawn_blocking(move || {
            let mut source = source
                .lock()
                .map_err(|_| io::Error::other("Native history source is unavailable"))?;
            match source.as_mut() {
                Some(source) => source.history_page(before.as_deref()),
                None if before.is_none() => Ok((Vec::new(), None)),
                None => Err(io::Error::other("Native history source is unavailable")),
            }
        })
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or(HISTORY_UNAVAILABLE)?;
        Ok(Reply::ChatHistory { items, next_cursor })
    }

    async fn list_chats(
        &self,
        project_id: String,
        cursor: Option<String>,
    ) -> Result<Reply, CommandError> {
        let entry = self
            .store
            .entries()
            .iter()
            .find(|entry| entry.project.project_id == project_id)
            .ok_or(CHAT_NOT_FOUND)?;
        if let Some(desktop) = self.linked_desktops.get(&project_id) {
            let workspace = entry.history_folder().ok_or(CHAT_NOT_FOUND)?;
            let (rows, next_cursor) = linked_history::catalog(desktop, workspace, &project_id, cursor.as_deref()).await?;
            let chats: Vec<_> = rows.into_iter().map(|(mut chat, _)| {
                chat.read_only |= self.native_audit.is_none();
                chat
            }).collect();
            self.refresh_catalog_titles(&chats).await;
            return Ok(Reply::Chats { chats, next_cursor });
        }
        let mut archived =
            if let (Some(history), Some(folder)) = (&self.native_history, entry.history_folder()) {
                let history = Arc::clone(history);
                let folder = folder.to_owned();
                let namespace = entry.history_namespace().to_owned();
                match tokio::task::spawn_blocking(move || {
                    history.list(&folder, &project_id, &namespace)
                })
                .await
                {
                    Ok(Ok(rows)) => rows,
                    _ if cursor.is_some() => return Err(HISTORY_UNAVAILABLE),
                    _ => {
                        eprintln!("Mac native history list is unavailable");
                        Vec::new()
                    }
                }
            } else {
                Vec::new()
            };
        self.refresh_catalog_titles(&archived).await;
        if let Some(workspace) = entry.history_folder() {
            let engine = if self.native_audit.is_some() { self.desktop.hello().await.ok() } else { None };
            for chat in &mut archived {
                chat.read_only = engine.is_none() || chat.execution.as_ref().is_some_and(|execution| {
                    execution.state != kraken::engine::CodexCatalogHandoff::Local
                });
            }
            if let Some(creations) = self.native_creations.get(&entry.project.project_id) {
                let rows = creations.lock().await;
                let saved: HashSet<_> = archived.iter().map(|chat| chat.chat_id.clone()).collect();
                let mut new_chats: Vec<_> = rows
                    .iter()
                    .rev()
                    .filter_map(|row| {
                        let (mut chat, _) = created_chat(
                            &entry.project.project_id,
                            workspace,
                            row.vendor,
                            row.thread.as_deref()?,
                        )?;
                        if saved.contains(&chat.chat_id) {
                            return None;
                        }
                        chat.read_only = engine.as_deref() != Some(&row.engine);
                        Some(chat)
                    })
                    .collect();
                new_chats.append(&mut archived);
                archived = new_chats;
            }
        }
        let mut preview = entry.chat.clone();
        preview.read_only = self.providers.models().is_empty();
        chat_page(&preview, archived, cursor.as_deref())
    }

    async fn refresh_catalog_titles(&self, chats: &[Chat]) {
        let updates: Vec<_> = {
            let rooms = self.native_rooms.lock().await;
            chats
                .iter()
                .filter_map(|chat| {
                    rooms
                        .get(&chat.chat_id)
                        .map(|room| (Arc::clone(room), &chat.title))
                })
                .collect()
        };
        for (room, title) in updates {
            let mut state = room.room.state.lock().await;
            if state.chat.title != *title {
                state.chat.title.clone_from(title);
                state.publish(
                    &room.room.events,
                    ChatUpdate::ChatTitleChanged {
                        title: title.clone(),
                    },
                );
            }
        }
    }

    fn native_scope(&self, chat_id: &str) -> Result<NativeScope, CommandError> {
        let (project_id, _) = chat_id
            .strip_prefix(NATIVE_CHAT_PREFIX)
            .and_then(|id| id.split_once(':'))
            .ok_or(CHAT_NOT_FOUND)?;
        let entry = self
            .store
            .entries()
            .iter()
            .find(|entry| entry.project.project_id == project_id)
            .ok_or(CHAT_NOT_FOUND)?;
        Ok(NativeScope {
            chat_id: chat_id.to_owned(),
            workspace: entry.history_folder().ok_or(CHAT_NOT_FOUND)?.to_owned(),
            namespace: entry.history_namespace().to_owned(),
            project_id: project_id.to_owned(),
        })
    }

    async fn load_native(&self, scope: NativeScope) -> Result<NativeTranscript, CommandError> {
        let history = Arc::clone(self.native_history.as_ref().ok_or(CHAT_NOT_FOUND)?);
        tokio::task::spawn_blocking(move || {
            history.open(
                &scope.workspace,
                &scope.project_id,
                &scope.chat_id,
                &scope.namespace,
            )
        })
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or(HISTORY_UNAVAILABLE)?
        .ok_or(CHAT_NOT_FOUND)
    }

    async fn open_native_chat(
        self: &Arc<Self>,
        chat_id: String,
        after: Option<&Position>,
        subscription: &mut Option<Subscription>,
    ) -> CommandResult {
        let existing = self.native_rooms.lock().await.get(&chat_id).cloned();
        if let Some(native) = existing {
            let state = native.room.state.lock().await;
            return native.room.open(&state, after, subscription, true);
        }

        let scope = self.native_scope(&chat_id)?;
        let desktop = self.desktop_for(&scope.project_id);
        let archive = if desktop.is_linked() {
            async {
                let (chat, target) = linked_history::resolve(&desktop, &scope).await?;
                let engine = desktop.hello().await.map_err(desktop_error)?;
                // Codex can list a newly reserved chat before it has a transcript.
                let draft = chat.title.is_empty() && !chat.read_only
                    && self.reserved_chat(&scope).await.is_some_and(|(_, reserved, epoch)| {
                        reserved == target && epoch == engine
                    });
                let (items, next) =
                    linked_history::history(&desktop, &engine, &target, &chat_id, None, draft).await?;
                Ok((chat, target, items, next.is_some(), None))
            }.await
        } else {
            self.load_native(scope.clone()).await.map(|transcript| {
                (transcript.chat, transcript.target, transcript.items, transcript.truncated, Some(transcript.source))
            })
        };
        let (mut chat, target, snapshot, source, reserved_engine) =
            match archive {
                Ok((chat, target, items, truncated, source)) => (
                    chat,
                    target,
                    StoredChat {
                        items: items.into(),
                        turn: None,
                        truncated,
                    },
                    source,
                    None,
                ),
                Err(CHAT_NOT_FOUND) => {
                    let (chat, target, engine) =
                        self.reserved_chat(&scope).await.ok_or(CHAT_NOT_FOUND)?;
                    (chat, target, StoredChat::default(), None, Some(engine))
                }
                Err(error) => return Err(error),
            };
        let inspected = if self.require_native_control().is_ok() {
            self.inspect_native(&desktop, &target, None).await.ok()
                .filter(|(engine, _)| reserved_engine.as_ref().is_none_or(|reserved| engine == reserved))
        } else {
            None
        };
        chat.read_only = inspected.is_none() || chat.execution.as_ref().is_some_and(|execution| {
            execution.state != kraken::engine::CodexCatalogHandoff::Local
        });
        let mut state = SharedChat::new(chat, snapshot);
        state.private_push.clone_from(&self.private_push);
        state.push.clone_from(&self.push);
        let store = Arc::clone(&self.store);
        let model_project = scope.project_id.clone();
        let model_chat = scope.chat_id.clone();
        state.model = tokio::task::spawn_blocking(move || {
            store.restore_native_model(&model_project, &model_chat)
        })
        .await
        .ok()
        .and_then(Result::ok)
        .ok_or(STORAGE_UNAVAILABLE)?;
        if let Some((engine, view)) = inspected.filter(|_| !state.chat.read_only) {
            state.native_turn = active_desktop_turn(&view).map(|id| (engine.clone(), id));
            state.native_engine = Some(engine);
            state.native_interaction = view.interaction.map(bind_native_interaction);
            state.native_plan = view.plan;
            state.native_queue = view.queue.unwrap_or_default();
            if view.running {
                state.turn = Some(chat_turn(&Uuid::new_v4().to_string(), TurnStatus::Running));
            }
        }

        let created = Arc::new(NativeRoom {
            room: ChatRoom::new(state),
            target,
            source: Arc::new(std::sync::Mutex::new(source)),
            reserved_engine,
            scope,
            desktop,
        });
        let (native, new) = {
            let mut rooms = self.native_rooms.lock().await;
            if let Some(existing) = rooms.get(&chat_id) {
                (Arc::clone(existing), false)
            } else {
                if rooms.len() >= NATIVE_ROOM_LIMIT {
                    return Err((ErrorCode::Unavailable, "Too many Mac chats are open."));
                }
                rooms.insert(chat_id.clone(), Arc::clone(&created));
                (created, true)
            }
        };
        let state = native.room.state.lock().await;
        let opened = native.room.open(&state, after, subscription, true);
        if new {
            tokio::spawn(Arc::clone(self).poll_native(Arc::clone(&native)));
        }
        opened
    }

    async fn reserved_chat(&self, scope: &NativeScope) -> Option<(Chat, Target, String)> {
        let creations = self.native_creations.get(&scope.project_id)?.lock().await;
        creations.iter().rev().find_map(|row| {
            let (chat, target) = created_chat(
                &scope.project_id,
                &scope.workspace,
                row.vendor,
                row.thread.as_deref()?,
            )?;
            (chat.chat_id == scope.chat_id).then(|| (chat, target, row.engine.clone()))
        })
    }

    async fn subscribed_native(
        &self,
        chat_id: &str,
        subscription: &Option<Subscription>,
    ) -> Result<Arc<NativeRoom>, CommandError> {
        if !subscription
            .as_ref()
            .is_some_and(|entry| entry.chat_id == chat_id)
        {
            return Err((ErrorCode::Conflict, "Open this Mac chat first."));
        }
        self.native_rooms
            .lock()
            .await
            .get(chat_id)
            .cloned()
            .ok_or(CHAT_NOT_FOUND)
    }

    fn require_native_control(&self) -> Result<(), CommandError> {
        self.native_audit.as_ref().map(|_| ()).ok_or(NATIVE_CHAT_READ_ONLY)
    }

    async fn inspect_native(
        &self,
        desktop: &DesktopClient,
        target: &Target,
        engine: Option<String>,
    ) -> Result<(String, DesktopView), DesktopFailure> {
        if let Some(engine) = engine {
            match desktop.inspect(&engine, target).await {
                Ok(view) => return Ok((engine, view)),
                Err(DesktopFailure::EngineChanged) => {}
                Err(error) => return Err(error),
            }
        }
        let engine = desktop.hello().await?;
        let view = desktop.inspect(&engine, target).await?;
        Ok((engine, view))
    }

    async fn native_tail(
        &self,
        native: &NativeRoom,
        look_for_archive: bool,
    ) -> Result<NativeTail, CommandError> {
        if native.desktop.is_linked() {
            let engine = native.desktop.hello().await.map_err(desktop_error)?;
            return match linked_history::history(
                &native.desktop, &engine, &native.target, &native.scope.chat_id, None, false,
            ).await {
                Ok((items, next)) => Ok(NativeTail { archived: true, update: Some((items, next.is_some())) }),
                Err(_) if !look_for_archive && native.reserved_engine.as_ref() == Some(&engine) => Ok(NativeTail::default()),
                Err(error) => Err(error),
            };
        }
        let source = Arc::clone(&native.source);
        let loaded = tokio::task::spawn_blocking(move || {
            source
                .lock()
                .map_err(|_| io::Error::other("Native history source is unavailable"))?
                .as_mut()
                .map(NativeSource::refresh)
                .transpose()
        })
        .await;
        let missing = match loaded {
            Ok(Ok(Some(update))) => {
                return Ok(NativeTail {
                    archived: true,
                    update,
                });
            }
            Ok(Ok(None)) if !look_for_archive => return Ok(NativeTail::default()),
            Ok(Ok(None)) => true,
            _ => false,
        };
        let replacement = match self.load_native(native.scope.clone()).await {
            Err(CHAT_NOT_FOUND) if missing => return Ok(NativeTail::default()),
            result => result?,
        };
        if replacement.target != native.target {
            return Err(HISTORY_UNAVAILABLE);
        }
        *native.source.lock().map_err(|_| HISTORY_UNAVAILABLE)? = Some(replacement.source);
        Ok(NativeTail {
            archived: true,
            update: Some((replacement.items, replacement.truncated)),
        })
    }

    async fn poll_native(self: Arc<Self>, native: Arc<NativeRoom>) {
        let mut interval = tokio::time::interval(NATIVE_POLL_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut active = Instant::now();
        loop {
            interval.tick().await;
            let (epoch, engine, pending, started, notification_pending) = {
                let state = native.room.state.lock().await;
                (
                    state.native_epoch,
                    state.native_engine.clone(),
                    state.native_submission.clone(),
                    state.turn.is_some(),
                    (state.private_push.as_ref().is_some_and(|sender| !sender.is_closed())
                        || state.push.is_some())
                        && state.turn.as_ref().is_some_and(|turn| turn.status == TurnStatus::Running),
                )
            };
            if native.room.events.receiver_count() > 0 || pending.is_some() || notification_pending {
                active = Instant::now();
            } else if active.elapsed() >= NATIVE_IDLE_LIFETIME {
                let mut rooms = self.native_rooms.lock().await;
                if native.room.events.receiver_count() == 0 {
                    if !rooms.get(&native.scope.chat_id).is_some_and(|room| Arc::ptr_eq(room, &native)) {
                        return;
                    }
                    if Arc::strong_count(&native) == 2 {
                        rooms.remove(&native.scope.chat_id);
                        return;
                    }
                }
            }

            let receipt = async {
                match pending.as_ref().filter(|submission| !submission.confirmed) {
                    Some(submission) => Some(
                        native.desktop
                            .receipt(&submission.engine, &submission.id)
                            .await,
                    ),
                    None => None,
                }
            };
            let (view, tail, receipt) = tokio::join!(
                async {
                    if self.require_native_control().is_ok() {
                        self.inspect_native(&native.desktop, &native.target, engine).await
                    } else {
                        Err(DesktopFailure::Unavailable)
                    }
                },
                self.native_tail(&native, started),
                receipt,
            );
            let mut state = native.room.state.lock().await;
            let view = view.ok().filter(|(engine, _)| {
                state.chat.execution.as_ref().is_none_or(|execution| {
                    execution.state == kraken::engine::CodexCatalogHandoff::Local
                }) && tail.as_ref().is_ok_and(|tail| {
                    tail.archived
                        || native
                            .reserved_engine
                            .as_ref()
                            .is_none_or(|reserved| engine == reserved)
                })
            });
            if let Ok(NativeTail {
                update: Some((items, truncated)),
                ..
            }) = tail
            {
                state.refresh_native_items(&native.room.events, items, truncated);
            }
            if state.native_epoch == epoch {
                state.refresh_native_view(&native.room.events, view, receipt);
            }
        }
    }

    async fn submit_native(
        &self,
        native: &NativeRoom,
        request_id: &str,
        text: String,
        attachments: &[PathBuf],
        reviewed: Option<ReviewedSkills>,
    ) -> Result<Reply, CommandError> {
        const SEND_UNKNOWN: CommandError = (
            ErrorCode::OutcomeUnknown,
            "The Mac has not confirmed Send. Check the transcript before sending again.",
        );
        if (text.trim().is_empty() && attachments.is_empty()) || text.len() > MESSAGE_LIMIT {
            return Err((ErrorCode::InvalidRequest, "Enter a message of up to 8 KiB"));
        }
        if reviewed.is_none() && native.target.model_prefix == "openai/" && explicit_skill_candidate(&text) {
            return Err(native_skill_review::REVIEW_REQUIRED);
        }
        let turn_id = submission_id(&native.scope.chat_id, request_id);
        if native.room.state.lock().await.native_requests.contains(&turn_id) {
            return Ok(Reply::TurnAccepted { turn_id });
        }
        let (engine, model, provider_model) = self.native_send_settings(native).await?;
        native.desktop.check_control(&engine, &native.target).await.map_err(desktop_error)?;
        if let Some(reviewed) = &reviewed {
            reviewed.verify(&engine, &native.target, &desktop_client::SkillOperation::Send {
                model: provider_model.clone(), effort: model.as_ref().and_then(|model| model.effort.clone()),
            })?;
        }
        {
            let mut state = native.room.state.lock().await;
            if state.native_requests.contains(&turn_id) {
                return Ok(Reply::TurnAccepted { turn_id });
            }
            if state.native_engine.as_ref() != Some(&engine) {
                return Err(NATIVE_CHAT_READ_ONLY);
            }
            if state.model != model {
                return Err((
                    ErrorCode::Conflict,
                    "The model selection changed before this send.",
                ));
            }
            if state
                .turn
                .as_ref()
                .is_some_and(|turn| turn.status == TurnStatus::Running)
                || state.native_submission.is_some()
            {
                return Err((ErrorCode::Conflict, "A turn is already running"));
            }
            state.native_epoch = state.native_epoch.wrapping_add(1);
            state.native_turn = None;
            state.native_submission = Some(NativeSubmission {
                id: turn_id.clone(),
                engine: engine.clone(),
                since: Instant::now(),
                confirmed: false,
                observed_running: false,
                last_item: state.items.back().map(|item| item.item_id.clone()),
            });
        }
        let result = tokio::time::timeout(SUBMISSION_START_LIMIT, async {
            let result = if let Some(reviewed) = &reviewed {
                reviewed.submit(&native.desktop, &turn_id).await
            } else {
                native.desktop.submit(
                    &engine, &native.target, &turn_id, &text, provider_model.as_deref(),
                    model.as_ref().and_then(|model| model.effort.as_deref()),
                    attachments,
                ).await
            };
            native.desktop.confirm_receipt(&engine, &turn_id, result).await
        }).await;

        let mut state = native.room.state.lock().await;
        if state.native_requests.contains(&turn_id) {
            return Ok(Reply::TurnAccepted { turn_id });
        }
        let pending = state
            .native_submission
            .as_ref()
            .is_some_and(|submission| submission.id == turn_id);
        match result {
            Ok(Ok(())) => {
                if pending {
                    state.native_epoch = state.native_epoch.wrapping_add(1);
                    state.native_submission.as_mut().expect("same submission").confirmed = true;
                    if !state.is_running(&turn_id) {
                        state.set_turn(&native.room.events, &turn_id, TurnStatus::Running);
                    }
                }
                state.remember_native_request(turn_id.clone());
                Ok(Reply::TurnAccepted { turn_id })
            }
            Err(_) | Ok(Err(DesktopFailure::UnknownRequest | DesktopFailure::EngineChanged
                | DesktopFailure::Unavailable | DesktopFailure::Transport)) => Err(SEND_UNKNOWN),
            Ok(Err(error)) => {
                if pending {
                    state.native_epoch = state.native_epoch.wrapping_add(1);
                    let (_, message) = desktop_error(error);
                    state.reject_native_submission(
                        &native.room.events,
                        message,
                    );
                }
                Err(desktop_error(error))
            }
        }
    }

    async fn native_send_settings(&self, native: &NativeRoom) -> Result<(String, Option<ModelSelection>, Option<String>), CommandError> {
        let (engine, model) = {
            let state = native.room.state.lock().await;
            (state.native_engine.clone().ok_or(NATIVE_CHAT_READ_ONLY)?, state.model.clone())
        };
        let provider_model = if let Some(model) = &model {
            let (catalog_engine, choices, _) = self.native_models(native).await?;
            if catalog_engine != engine {
                return Err(NATIVE_CHAT_READ_ONLY);
            }
            if !native_model_available(&choices, model) {
                return Err(MODEL_UNAVAILABLE);
            }
            let name = model.model_id.strip_prefix(native.target.model_prefix).ok_or(MODEL_UNAVAILABLE)?;
            Some(if native.target.model_prefix == "anthropic/" { format!("{CLAUDE_MODEL_PREFIX}{name}") } else { name.to_owned() })
        } else {
            None
        };
        Ok((engine, model, provider_model))
    }

    async fn followup_native(
        &self,
        native: &NativeRoom,
        request_id: &str,
        expected_public_turn: Option<&str>,
        text: String,
        attachments: &[PathBuf],
        mode: FollowupMode,
        reviewed: Option<ReviewedSkills>,
    ) -> Result<Reply, CommandError> {
        const PENDING: CommandError = (
            ErrorCode::Unavailable,
            "The Mac did not confirm this follow-up. Check the chat before trying again.",
        );
        if (text.trim().is_empty() && attachments.is_empty()) || text.len() > MESSAGE_LIMIT {
            return Err((ErrorCode::InvalidRequest, "Enter a message of up to 8 KiB"));
        }
        if reviewed.is_none() && native.target.model_prefix == "openai/" && explicit_skill_candidate(&text) {
            return Err(native_skill_review::REVIEW_REQUIRED);
        }
        let scope = match mode {
            FollowupMode::Queue => "queue",
            FollowupMode::Steer => "steer",
        };
        let id = submission_id(&format!("{scope}:{}", native.scope.chat_id), request_id);
        let success = || match mode {
            FollowupMode::Queue => Reply::Queued {
                queue_id: id.clone(),
            },
            FollowupMode::Steer => Reply::Accepted,
        };
        if native.room.state.lock().await.native_requests.contains(&id) {
            return Ok(success());
        }
        let (engine, public_turn) = native_followup_scope(native, expected_public_turn).await?;
        let provider_turn = wait_for_native_turn(&native.room.state, &engine, &public_turn).await?;
        if let Some(reviewed) = &reviewed {
            reviewed.verify(&engine, &native.target, &skill_operation_for_followup(mode, provider_turn.clone()))?;
        }

        let result = tokio::time::timeout(NATIVE_OPERATION_TIMEOUT, async {
            let result = if let Some(reviewed) = &reviewed {
                reviewed.submit(&native.desktop, &id).await
            } else {
                native.desktop.followup(
                    &engine,
                    &native.target,
                    Followup {
                        request_id: &id,
                        turn_id: &provider_turn,
                        text: &text,
                        attachments,
                        mode,
                    },
                )
                .await
            };
            native.desktop.confirm_receipt(&engine, &id, result).await
        })
        .await
        .map_err(|_| PENDING)?;
        match result {
            Ok(()) => {
                let mut state = native.room.state.lock().await;
                if state.native_requests.len() == REPLAY_LIMIT {
                    state.native_requests.pop_front();
                }
                if !state.native_requests.contains(&id) {
                    state.native_requests.push_back(id.clone());
                }
                Ok(success())
            }
            Err(DesktopFailure::UnknownRequest | DesktopFailure::EngineChanged) => Err(PENDING),
            Err(DesktopFailure::Busy) => Err(TURN_GONE),
            Err(error) => Err(desktop_error(error)),
        }
    }

    async fn stop_native(&self, native: &NativeRoom, turn_id: &str) -> Result<Reply, CommandError> {
        const PENDING: CommandError = (ErrorCode::Unavailable, "The Mac has not confirmed Stop yet.");
        let id = submission_id(&format!("stop:{}", native.scope.chat_id), turn_id);
        let engine = {
            let state = native.room.state.lock().await;
            if state.native_requests.contains(&id) {
                return Ok(Reply::Accepted);
            }
            if !state.is_running(turn_id) {
                return Err(TURN_GONE);
            }
            state.native_engine.clone().ok_or(NATIVE_CHAT_READ_ONLY)?
        };
        let provider_turn = wait_for_native_turn(&native.room.state, &engine, turn_id).await?;
        let result = tokio::time::timeout(NATIVE_OPERATION_TIMEOUT, async {
            let result = native.desktop.stop(&engine, &native.target, &id, &provider_turn).await;
            native.desktop.confirm_receipt(&engine, &id, result).await
        })
        .await
        .map_err(|_| PENDING)?;
        match result {
            Ok(()) => {
                let mut state = native.room.state.lock().await;
                if !state.native_requests.contains(&id) {
                    if state.native_requests.len() == REPLAY_LIMIT {
                        state.native_requests.pop_front();
                    }
                    state.native_requests.push_back(id);
                }
                Ok(Reply::Accepted)
            }
            Err(DesktopFailure::UnknownRequest | DesktopFailure::EngineChanged) => Err(PENDING),
            Err(DesktopFailure::Busy) => Err(TURN_GONE),
            Err(error) => Err(desktop_error(error)),
        }
    }

    async fn native_goal(
        &self,
        native: &NativeRoom,
        mut change: Option<GoalChange>,
    ) -> Result<Reply, CommandError> {
        if native.target.model_prefix != "openai/" {
            return if change.is_none() {
                Ok(Reply::Goal { goal: None })
            } else {
                Err((ErrorCode::Unsupported, "Goals are available in Codex chats."))
            };
        }
        let engine = {
            let state = native.room.state.lock().await;
            if state.chat.read_only && change.is_some() {
                return Err(NATIVE_CHAT_READ_ONLY);
            }
            let Some(engine) = state.native_engine.clone() else {
                return if change.is_none() {
                    Ok(Reply::Goal { goal: None })
                } else {
                    Err(NATIVE_CHAT_READ_ONLY)
                };
            };
            engine
        };
        if let Some(change) = change.as_mut() {
            let revision = change.revision_mut();
            let Some((bound_engine, value)) = revision.split_once(':') else {
                return Err((ErrorCode::Conflict, "The goal changed. Try again."));
            };
            if bound_engine != engine
                || value.len() != 64
                || !value.bytes().all(|byte| byte.is_ascii_hexdigit())
            {
                return Err((ErrorCode::Conflict, "The goal changed. Try again."));
            }
            *revision = value.to_owned();
        }
        let updating = change.is_some();
        let mut goal = native
            .desktop
            .goal(&engine, &native.target, change)
            .await
            .map_err(|error| {
                if updating && error == DesktopFailure::Busy {
                    (ErrorCode::Conflict, "The goal or its turn changed. Try again.")
                } else {
                    desktop_error(error)
                }
            })?;
        if let Some(revision) = goal.as_mut().and_then(|goal| goal.revision.as_mut()) {
            *revision = format!("{engine}:{revision}");
        }
        Ok(Reply::Goal { goal })
    }

    async fn resolve_native(
        &self,
        native: &NativeRoom,
        request: u64,
        interaction_id: &str,
        decision: NativeDecision,
        actor: Option<&Actor>,
    ) -> Result<Reply, CommandError> {
        const AUDIT_UNAVAILABLE: CommandError = (ErrorCode::Unavailable, "Kraken could not record this approval.");
        let audit = Arc::clone(self.native_audit.as_ref().ok_or(NATIVE_CHAT_READ_ONLY)?);
        let actor = actor.cloned().ok_or(AUDIT_UNAVAILABLE)?;
        let (engine, pending) = {
            let mut state = native.room.state.lock().await;
            state.check_native_interaction(request, interaction_id)?;
            if state.native_deciding.as_deref() == Some(interaction_id) {
                return Err((ErrorCode::Conflict, "Kraken is already confirming this Mac request."));
            }
            let engine = state.native_engine.clone().ok_or(NATIVE_CHAT_READ_ONLY)?;
            let pending = state.native_interaction.clone().expect("checked pending interaction");
            state.native_deciding = Some(interaction_id.into());
            state.native_epoch = state.native_epoch.wrapping_add(1);
            (engine, pending)
        };
        let audit_engine = engine.clone();
        let chat_id = native.scope.chat_id.clone();
        let audit_decision = decision.clone();
        let written = tokio::task::spawn_blocking(move || {
            audit.lock().map_err(|_| io::Error::other("Approval audit lock poisoned"))?
                .record_native(&actor, &chat_id, &audit_engine, &pending, &audit_decision)
        }).await.is_ok_and(|result| result.is_ok());
        let delivered = if written {
            Some(native.desktop.resolve(&engine, &native.target, request, decision).await)
        } else {
            None
        };
        let mut state = native.room.state.lock().await;
        // An uncertain provider write may still settle. Hold the claim for
        // this prompt until the owner reports a different one.
        if !matches!(delivered, Some(Err(DesktopFailure::Transport | DesktopFailure::Unavailable)))
            && state.native_deciding.as_deref() == Some(interaction_id)
        {
            state.native_deciding = None;
        }
        if matches!(delivered, Some(Ok(()))) && state.native_interaction.as_ref()
            .is_some_and(|pending| pending.interaction_id == interaction_id)
        {
            state.native_epoch = state.native_epoch.wrapping_add(1);
            state.set_native_interaction(&native.room.events, None, true);
        }
        delivered.ok_or(AUDIT_UNAVAILABLE)?.map(|()| Reply::Accepted).map_err(desktop_error)
    }

    async fn native_models(
        &self,
        native: &NativeRoom,
    ) -> Result<(String, Vec<ModelChoice>, bool), CommandError> {
        let engine = {
            let state = native.room.state.lock().await;
            let engine = state.native_engine.as_ref().ok_or(NATIVE_CHAT_READ_ONLY)?;
            if let Some(catalog) = state.native_models.as_ref().filter(|catalog| {
                catalog.engine == *engine && catalog.fetched.elapsed() < NATIVE_MODEL_TTL
            }) {
                return Ok((engine.clone(), catalog.choices.clone(), catalog.incomplete));
            }
            engine.clone()
        };
        let (native_models, incomplete) = native
            .desktop
            .models(&engine, &native.target)
            .await
            .map_err(desktop_error)?;
        let choices = native_model_choices(native.target.model_prefix, native_models);
        let mut state = native.room.state.lock().await;
        if state.native_engine.as_ref() != Some(&engine) {
            return Err(NATIVE_CHAT_READ_ONLY);
        }
        state.native_models = Some(NativeModelCatalog {
            engine: engine.clone(),
            fetched: Instant::now(),
            choices: choices.clone(),
            incomplete,
        });
        Ok((engine, choices, incomplete))
    }

    async fn change_native_model(
        &self,
        native: &NativeRoom,
        model: ModelSelection,
    ) -> Result<Reply, CommandError> {
        let (engine, choices, _) = self.native_models(native).await?;
        if !native_model_available(&choices, &model) {
            return Err(MODEL_UNAVAILABLE);
        }
        let mut state = native.room.state.lock().await;
        if state.native_engine.as_ref() != Some(&engine) {
            return Err(NATIVE_CHAT_READ_ONLY);
        }
        if state
            .turn
            .as_ref()
            .is_some_and(|turn| turn.status == TurnStatus::Running)
        {
            return Err((ErrorCode::Conflict, "Wait for the Mac turn to finish."));
        }
        if state.model.as_ref() != Some(&model) {
            let store = Arc::clone(&self.store);
            let project_id = native.scope.project_id.clone();
            let chat_id = native.scope.chat_id.clone();
            let model = tokio::task::spawn_blocking(move || {
                store.save_native_model(&project_id, &chat_id, &model)?;
                Ok::<_, io::Error>(model)
            })
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or(STORAGE_UNAVAILABLE)?;
            state.model = Some(model.clone());
            state.publish(&native.room.events, ChatUpdate::ModelChanged { model });
        }
        Ok(Reply::Accepted)
    }

    async fn send(self: &Arc<Self>, chat_id: &str, text: String) -> Result<Reply, CommandError> {
        let room = self.chats.get(chat_id).ok_or(CHAT_NOT_FOUND)?;
        let mut state = room.state.lock().await;
        state.check_storage()?;
        if text.trim().is_empty() || text.len() > MESSAGE_LIMIT {
            return Err((ErrorCode::InvalidRequest, "Enter a message of up to 8 KiB"));
        }
        if state
            .turn
            .as_ref()
            .is_some_and(|turn| turn.status == TurnStatus::Running)
        {
            return Err((ErrorCode::Conflict, "A turn is already running"));
        }
        let model = state
            .model
            .as_ref()
            .filter(|model| self.providers.accepts(model))
            .ok_or(MODEL_UNAVAILABLE)?
            .clone();
        let used_bytes = state
            .items
            .iter()
            .map(|item| item.text.len())
            .sum::<usize>();
        if state.items.len() + 2 > MAX_STORED_ITEMS
            || used_bytes + text.len() + TEXT_REPLY_LIMIT > MAX_STORED_TEXT_BYTES
        {
            return Err((
                ErrorCode::Conflict,
                "This chat has reached its storage limit. Its saved messages are preserved.",
            ));
        }
        let store = Arc::clone(&self.store);
        let context_chat = chat_id.to_owned();
        let context = tokio::task::spawn_blocking(move || store.context_for_chat(&context_chat))
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or((
                ErrorCode::Unavailable,
                "The files shared with this workspace are unavailable on the Mac.",
            ))?;
        let prompt = remote_chat::prompt(&state.items, &text, &context);
        let turn_id = Uuid::new_v4().to_string();
        let item = chat_item(&turn_id, ItemKind::User, text);
        let turn = chat_turn(&turn_id, TurnStatus::Running);
        self.persist(room, &mut state, turn, Some(item)).await?;
        let job = tokio::spawn(Arc::clone(self).complete_turn(
            Arc::clone(room),
            turn_id.clone(),
            prompt,
            model,
        ));
        state.text_job = Some(job.abort_handle());
        Ok(Reply::TurnAccepted { turn_id })
    }

    async fn stop(&self, chat_id: &str, turn_id: String) -> Result<Reply, CommandError> {
        let room = self.chats.get(chat_id).ok_or(CHAT_NOT_FOUND)?;
        let mut state = room.state.lock().await;
        state.check_storage()?;
        if !state.is_running(&turn_id) {
            return Err((ErrorCode::Conflict, "The turn is no longer running"));
        }
        self.persist(
            room,
            &mut state,
            chat_turn(&turn_id, TurnStatus::Stopped),
            None,
        )
        .await?;
        if let Some(job) = state.text_job.take() {
            job.abort();
        }
        Ok(Reply::Accepted)
    }

    async fn complete_turn(
        self: Arc<Self>,
        room: Arc<ChatRoom>,
        turn_id: String,
        prompt: String,
        model: ModelSelection,
    ) {
        let reply = self.providers.respond(prompt, &model).await;
        let mut state = room.state.lock().await;
        if !state.is_running(&turn_id) {
            return;
        }
        state.text_job = None;
        let (turn, item) = match reply {
            Ok(text) => (
                chat_turn(&turn_id, TurnStatus::Completed),
                Some(chat_item(&turn_id, ItemKind::Assistant, text)),
            ),
            Err(error) => {
                eprintln!("Mac text-only turn failed: {}", error.kind());
                (
                    Turn {
                        turn_id,
                        status: TurnStatus::Failed,
                        message: Some(
                            "The selected provider could not complete this reply.".into(),
                        ),
                    },
                    None,
                )
            }
        };
        let _ = self.persist(&room, &mut state, turn, item).await;
    }

    async fn persist(
        &self,
        room: &ChatRoom,
        state: &mut SharedChat,
        turn: Turn,
        item: Option<Item>,
    ) -> Result<(), CommandError> {
        let mut snapshot = StoredChat {
            items: state.items.clone(),
            turn: Some(turn.clone()),
            truncated: state.truncated,
        };
        if let Some(item) = &item {
            snapshot.items.push_back(item.clone());
        }
        let store = Arc::clone(&self.store);
        let chat_id = state.chat.chat_id.clone();
        let saved = tokio::task::spawn_blocking(move || {
            store.save_chat(&chat_id, &snapshot)?;
            Ok::<_, io::Error>(snapshot)
        })
        .await;
        if let Ok(Ok(snapshot)) = saved {
            state.items = snapshot.items;
            state.turn = snapshot.turn;
            if let Some(item) = item {
                state.publish(&room.events, ChatUpdate::ItemUpserted { item });
            }
            state.publish(&room.events, ChatUpdate::TurnChanged { turn });
            return Ok(());
        }
        eprintln!("Mac workspace chat could not be saved");
        Err(state.storage_unavailable(&room.events))
    }
}

fn chat_page(
    writable: &Chat,
    archived: Vec<Chat>,
    cursor: Option<&str>,
) -> Result<Reply, CommandError> {
    let start = match cursor {
        Some(cursor) => archived
            .iter()
            .position(|chat| chat.chat_id == cursor)
            .map(|position| position + 1)
            .filter(|position| *position < archived.len())
            .ok_or(CHAT_NOT_FOUND)?,
        None => 0,
    };
    let total = archived.len();
    let mut chats: Vec<_> = archived
        .into_iter()
        .skip(start)
        .take(NATIVE_HISTORY_PAGE_SIZE)
        .collect();
    let next_cursor = if start + NATIVE_HISTORY_PAGE_SIZE < total {
        chats.last().map(|chat| chat.chat_id.clone())
    } else {
        chats.push(writable.clone());
        None
    };
    Ok(Reply::Chats { chats, next_cursor })
}

fn submission_id(chat_id: &str, request_id: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"kraken-native-submission-v1\0");
    hash.update(chat_id.as_bytes());
    hash.update(b"\0");
    hash.update(request_id.as_bytes());
    let digest = hash.finalize();
    let mut bytes: [u8; 16] = digest[..16].try_into().expect("SHA-256 prefix");
    // The desktop accepts a canonical UUID. The scope and request make retries identifiable.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes).to_string()
}

fn bind_native_interaction(prompt: NativeInteraction) -> BoundNativeInteraction {
    BoundNativeInteraction { interaction_id: Uuid::new_v4().to_string(), prompt }
}

fn interaction_request(interaction: &NativeInteraction) -> u64 {
    match interaction {
        NativeInteraction::Command { request, .. }
        | NativeInteraction::Questions { request, .. }
        | NativeInteraction::McpElicitation { request, .. }
        | NativeInteraction::Permissions { request, .. }
        | NativeInteraction::ProjectChat { request, .. } => *request,
    }
}

const FRONTEND_ID_REQUIRED: CommandError = (ErrorCode::InvalidRequest, "Reconnect to Kraken and try again.");

fn desktop_error(error: DesktopFailure) -> CommandError {
    match error {
        DesktopFailure::InvalidRequest => (
            ErrorCode::InvalidRequest,
            "The desktop declined this request.",
        ),
        DesktopFailure::WrongWorkspace | DesktopFailure::WrongProvider => CHAT_NOT_FOUND,
        DesktopFailure::Busy => (ErrorCode::Conflict, "This Mac chat is already working."),
        DesktopFailure::SkillReviewExpired => native_skill_review::REVIEW_EXPIRED,
        DesktopFailure::ChatControlDenied => (
            ErrorCode::Conflict,
            "Update Kraken on the device running this chat, then retry.",
        ),
        DesktopFailure::UnknownRequest => (
            ErrorCode::Conflict,
            "This Mac request is no longer pending.",
        ),
        DesktopFailure::Transport | DesktopFailure::Unavailable | DesktopFailure::EngineChanged => {
            NATIVE_CHAT_READ_ONLY
        }
    }
}

async fn native_followup_scope(native: &NativeRoom, expected_public_turn: Option<&str>) -> Result<(String, String), CommandError> {
    let state = native.room.state.lock().await;
    let turn = state.turn.as_ref().filter(|turn| turn.status == TurnStatus::Running).ok_or(TURN_GONE)?;
    if expected_public_turn.is_some_and(|expected| expected != turn.turn_id) {
        return Err(TURN_GONE);
    }
    Ok((state.native_engine.clone().ok_or(NATIVE_CHAT_READ_ONLY)?, turn.turn_id.clone()))
}

async fn wait_for_native_turn(
    state: &Mutex<SharedChat>,
    engine: &str,
    public_turn: &str,
) -> Result<String, CommandError> {
    tokio::time::timeout(NATIVE_FOLLOWUP_START_GRACE, async {
        loop {
            {
                let state = state.lock().await;
                if !state.is_running(public_turn) || state.native_engine.as_deref() != Some(engine)
                {
                    return Err(TURN_GONE);
                }
                if let Some((bound_engine, turn)) = state.native_turn.as_ref() {
                    return if bound_engine == engine {
                        Ok(turn.clone())
                    } else {
                        Err(TURN_GONE)
                    };
                }
                if !state.native_submission.as_ref().is_some_and(|submission| {
                    submission.id == public_turn && submission.engine == engine
                }) {
                    return Err(TURN_GONE);
                }
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    })
    .await
    .map_err(|_| {
        (
            ErrorCode::Unavailable,
            "The Mac is still starting this turn.",
        )
    })?
}

fn active_desktop_turn(view: &DesktopView) -> Option<String> {
    view.turn_id
        .as_ref()
        .filter(|id| {
            view.running && !id.is_empty() && id.len() <= 128 && !id.chars().any(char::is_control)
        })
        .cloned()
}

fn desktop_outcome(outcome: Option<&str>) -> Option<TurnStatus> {
    match outcome {
        Some("completed") => Some(TurnStatus::Completed),
        Some("failed") => Some(TurnStatus::Failed),
        Some("stopped") => Some(TurnStatus::Stopped),
        _ => None,
    }
}

fn native_model_choices(prefix: &str, models: Vec<NativeModel>) -> Vec<ModelChoice> {
    let mut seen = HashSet::new();
    let provider_label = if prefix == "anthropic/" {
        "Anthropic"
    } else {
        "OpenAI"
    };
    models
        .into_iter()
        .filter_map(|model| {
            let id = if prefix == "anthropic/" {
                model
                    .id
                    .strip_prefix(CLAUDE_MODEL_PREFIX)
                    .unwrap_or(&model.id)
            } else {
                &model.id
            };
            if id.is_empty()
                || id.len() > 128
                || id.chars().any(char::is_control)
                || id.starts_with("openai/")
                || id.starts_with("anthropic/")
                || id.starts_with(CLAUDE_MODEL_PREFIX)
                || !seen.insert(id.to_owned())
            {
                return None;
            }
            let label = if model.label.trim().is_empty() {
                id.to_owned()
            } else {
                model.label
            };
            Some(ModelChoice {
                model_id: format!("{prefix}{id}"),
                label,
                provider_label: provider_label.into(),
                efforts: model.efforts,
            })
        })
        .collect()
}

fn native_model_available(choices: &[ModelChoice], selected: &ModelSelection) -> bool {
    choices.iter().any(|choice| {
        choice.model_id == selected.model_id
            && selected
                .effort
                .as_ref()
                .is_none_or(|effort| choice.efforts.contains(effort))
    })
}

impl SharedChat {
    fn new(chat: Chat, snapshot: StoredChat) -> Self {
        Self {
            sequence: ChatSequence::new(
                chat.chat_id.clone(),
                Position {
                    stream_id: Uuid::new_v4().to_string(),
                    sequence: Sequence::ZERO,
                },
            ),
            chat,
            engine: None,
            connection_check: false,
            history: VecDeque::new(),
            items: snapshot.items,
            truncated: snapshot.truncated,
            turn: snapshot.turn,
            model: None,
            audit: None,
            text_job: None,
            storage_failed: false,
            native_engine: None,
            native_turn: None,
            native_models: None,
            native_interaction: None,
            native_deciding: None,
            native_plan: None,
            native_queue: QueueView::default(),
            native_submission: None,
            native_epoch: 0,
            native_requests: VecDeque::new(),
            private_push: None,
            push: None,
            notified: VecDeque::new(),
        }
    }

    fn refresh_native_items(
        &mut self,
        events: &broadcast::Sender<LiveUpdate>,
        items: Vec<Item>,
        truncated: bool,
    ) {
        if self.truncated != truncated
            || self
                .items
                .iter()
                .any(|old| !items.iter().any(|new| new.item_id == old.item_id))
        {
            self.items = items.into();
            self.truncated = truncated;
            self.reset_native_stream(events);
            return;
        }
        let changed: Vec<_> = items
            .iter()
            .filter(|new| !self.items.iter().any(|old| old == *new))
            .cloned()
            .collect();
        self.items = items.into();
        for item in changed {
            self.publish(events, ChatUpdate::ItemUpserted { item });
        }
    }

    fn reset_native_stream(&mut self, events: &broadcast::Sender<LiveUpdate>) {
        self.sequence = ChatSequence::new(
            self.chat.chat_id.clone(),
            Position {
                stream_id: Uuid::new_v4().to_string(),
                sequence: Sequence::ZERO,
            },
        );
        self.history.clear();
        let _ = events.send(LiveUpdate::SnapshotRequired);
    }

    fn check_native_interaction(&self, request: u64, interaction_id: &str) -> Result<(), CommandError> {
        self.native_interaction.as_ref()
            .filter(|pending| pending.interaction_id == interaction_id && interaction_request(&pending.prompt) == request)
            .map(|_| ())
            .ok_or((ErrorCode::Conflict, "This Mac request is no longer pending."))
    }

    fn set_native_interaction(
        &mut self,
        events: &broadcast::Sender<LiveUpdate>,
        interaction: Option<NativeInteraction>,
        same_engine: bool,
    ) {
        let previous = self.native_interaction.as_ref().map(|pending| &pending.prompt);
        if previous != interaction.as_ref() || (!same_engine && interaction.is_some()) {
            self.native_interaction = interaction.map(bind_native_interaction);
            self.publish(events, ChatUpdate::NativeInteractionChanged { interaction: self.native_interaction.clone() });
        }
    }

    fn set_native_work(
        &mut self,
        events: &broadcast::Sender<LiveUpdate>,
        plan: Option<String>,
        queue: QueueView,
    ) {
        if self.native_plan != plan {
            self.native_plan = plan.clone();
            self.publish(events, ChatUpdate::PlanChanged { plan });
        }
        if self.native_queue != queue {
            let update = ChatUpdate::QueueChanged { queue: queue.items.clone(), truncated: queue.truncated };
            self.native_queue = queue;
            self.publish(events, update);
        }
    }

    fn finish_native_submission(
        &mut self,
        events: &broadcast::Sender<LiveUpdate>,
        status: TurnStatus,
        message: Option<&str>,
    ) {
        if let Some(submission) = self.native_submission.take() {
            let turn = Turn {
                turn_id: submission.id,
                status,
                message: message.map(str::to_owned),
            };
            self.record(events, ChatUpdate::TurnChanged { turn });
        }
    }

    fn refresh_native_view(
        &mut self,
        events: &broadcast::Sender<LiveUpdate>,
        view: Option<(String, DesktopView)>,
        receipt: Option<Result<Receipt, DesktopFailure>>,
    ) {
        let read_only = view.is_none();
        if self.chat.read_only != read_only {
            self.chat.read_only = read_only;
            self.reset_native_stream(events);
        }
        let unavailable =
            "Kraken could not confirm this Mac turn. Check the transcript before sending again.";
        let Some((engine, view)) = view else {
            self.native_engine = None;
            self.set_native_interaction(events, None, false);
            self.set_native_work(events, None, QueueView::default());
            if self
                .native_submission
                .as_ref()
                .is_some_and(|turn| turn.since.elapsed() >= SUBMISSION_START_LIMIT)
            {
                self.reject_native_submission(events, unavailable);
            }
            return;
        };
        let same_engine = self.native_engine.as_deref() == Some(engine.as_str());
        self.native_engine = Some(engine.clone());
        if matches!(receipt, Some(Ok(Receipt::Accepted)))
            && let Some(submission) = self.native_submission.as_ref().filter(|sent| sent.engine == engine)
        {
            let id = submission.id.clone();
            self.remember_native_request(id.clone());
            if !self.is_running(&id) {
                self.set_turn(events, &id, TurnStatus::Running);
            }
        }
        let provider_turn = active_desktop_turn(&view).map(|id| (engine.clone(), id));
        self.set_native_interaction(events, view.interaction, same_engine);
        self.set_native_work(events, view.plan, view.queue.unwrap_or_default());
        let outcome = desktop_outcome(view.outcome.as_deref());
        if self
            .native_turn
            .as_ref()
            .is_some_and(|previous| view.running && provider_turn.as_ref() != Some(previous))
        {
            // Consecutive provider turns can be observed without an idle poll.
            // A request for the earlier public turn must not target its successor.
            self.native_submission = None;
            self.native_turn = provider_turn;
            self.set_turn(events, &Uuid::new_v4().to_string(), TurnStatus::Running);
            return;
        }
        if let Some(submission) = &mut self.native_submission {
            if matches!(receipt, Some(Ok(Receipt::Accepted))) {
                submission.confirmed = true;
            }
            if submission.engine != engine {
                self.reject_native_submission(events, unavailable);
                return;
            }
            let age = submission.since.elapsed();
            if !submission.confirmed {
                let rejected = match receipt {
                    Some(Err(DesktopFailure::UnknownRequest)) => age >= RECEIPT_GRACE,
                    Some(Err(DesktopFailure::Transport)) | Some(Ok(Receipt::Pending)) | None => {
                        false
                    }
                    Some(Err(_)) => true,
                    Some(Ok(Receipt::Accepted)) => false,
                };
                if rejected || age >= SUBMISSION_START_LIMIT {
                    self.reject_native_submission(events, unavailable);
                }
                return;
            }
            if view.running {
                let public_id = submission.id.clone();
                if provider_turn.is_some() {
                    submission.observed_running = true;
                    self.native_turn = provider_turn;
                }
                if !self.is_running(&public_id) {
                    self.set_turn(events, &public_id, TurnStatus::Running);
                }
                return;
            }
            self.native_turn = None;
            let has_new_item =
                self.items.back().map(|item| &item.item_id) != submission.last_item.as_ref();
            if submission.observed_running
                || has_new_item
                || age >= RECEIPT_GRACE && outcome.is_some()
            {
                let status = outcome.unwrap_or(TurnStatus::Completed);
                let message = (status == TurnStatus::Failed)
                    .then_some("The Mac could not complete this turn.");
                self.finish_native_submission(events, status, message);
            } else if age >= SUBMISSION_START_LIMIT {
                self.finish_native_submission(events, TurnStatus::Failed, Some(unavailable));
            }
            return;
        }
        self.native_turn = provider_turn;
        let active = self
            .turn
            .as_ref()
            .filter(|turn| turn.status == TurnStatus::Running)
            .map(|turn| turn.turn_id.clone());
        match (active, view.running) {
            (None, true) => self.set_turn(events, &Uuid::new_v4().to_string(), TurnStatus::Running),
            (Some(id), false) => {
                self.set_turn(events, &id, outcome.unwrap_or(TurnStatus::Completed))
            }
            _ => {}
        }
    }

    fn reject_native_submission(&mut self, events: &broadcast::Sender<LiveUpdate>, message: &str) {
        let published = self.native_submission.as_ref().is_some_and(|submission| {
            self.turn.as_ref().is_some_and(|turn| turn.turn_id == submission.id)
        });
        if published {
            self.finish_native_submission(events, TurnStatus::Failed, Some(message));
        } else {
            self.native_submission = None;
        }
    }

    fn remember_native_request(&mut self, id: String) {
        if !self.native_requests.contains(&id) {
            if self.native_requests.len() == REPLAY_LIMIT {
                self.native_requests.pop_front();
            }
            self.native_requests.push_back(id);
        }
    }

    fn check_storage(&self) -> Result<(), CommandError> {
        if self.storage_failed {
            return Err(STORAGE_UNAVAILABLE);
        }
        Ok(())
    }

    fn storage_unavailable(&mut self, events: &broadcast::Sender<LiveUpdate>) -> CommandError {
        self.storage_failed = true;
        if let Some(job) = self.text_job.take() {
            job.abort();
        }
        let _ = events.send(LiveUpdate::StorageUnavailable);
        STORAGE_UNAVAILABLE
    }

    fn open(
        &self,
        after: Option<&Position>,
        through: &Position,
        bounded: bool,
    ) -> (OpenSync, Vec<Publication>) {
        if let Some(after) = after {
            let oldest = self.history.front().map_or(0, |entry| {
                u64::from(entry.position.sequence).saturating_sub(1)
            });
            if after.stream_id == through.stream_id
                && after.sequence <= through.sequence
                && u64::from(after.sequence) >= oldest
            {
                return (
                    OpenSync::Replay,
                    self.history
                        .iter()
                        .filter(|entry| entry.position.sequence > after.sequence)
                        .cloned()
                        .collect(),
                );
            }
        }
        let item_count = if bounded {
            let mut remaining = TEXT_SNAPSHOT_BUDGET;
            self.items
                .iter()
                .rev()
                .take_while(|item| {
                    // Reserve room for Protobuf metadata alongside UTF-8 text.
                    let bytes = item.text.len() + item.item_id.len() + item.turn_id.len() + 256;
                    if bytes > remaining {
                        return false;
                    }
                    remaining -= bytes;
                    true
                })
                .count()
        } else {
            self.items.len()
        };
        let skipped = self.items.len() - item_count;
        (
            OpenSync::Snapshot(Box::new(ChatSnapshot {
                chat: self.chat.clone(),
                items: self.items.iter().skip(skipped).cloned().collect(),
                transcript_truncated: self.truncated || skipped > 0,
                turn: self.turn.clone(),
                pending_approvals: self
                    .engine
                    .as_ref()
                    .and_then(EngineChat::pending_approval)
                    .cloned()
                    .into_iter()
                    .collect(),
                native_interaction: self.native_interaction.clone(),
                plan: self.native_plan.clone(),
                quota: Vec::new(),
                queue: self.native_queue.items.clone(),
                queue_truncated: self.native_queue.truncated,
                model: self.model.clone(),
            })),
            Vec::new(),
        )
    }

    fn is_running(&self, turn_id: &str) -> bool {
        self.turn
            .as_ref()
            .is_some_and(|turn| turn.turn_id == turn_id && turn.status == TurnStatus::Running)
    }

    fn set_turn(&mut self, events: &broadcast::Sender<LiveUpdate>, id: &str, status: TurnStatus) {
        let turn = chat_turn(id, status);
        self.record(events, ChatUpdate::TurnChanged { turn });
    }

    fn add_item(
        &mut self,
        events: &broadcast::Sender<LiveUpdate>,
        turn_id: &str,
        kind: ItemKind,
        text: String,
    ) {
        let item = chat_item(turn_id, kind, text);
        self.record(events, ChatUpdate::ItemUpserted { item });
    }

    fn record(&mut self, events: &broadcast::Sender<LiveUpdate>, update: ChatUpdate) {
        match &update {
            ChatUpdate::TurnChanged { turn } => self.turn = Some(turn.clone()),
            ChatUpdate::ItemUpserted { item } => {
                if let Some(existing) = self
                    .items
                    .iter_mut()
                    .find(|entry| entry.item_id == item.item_id)
                {
                    *existing = item.clone();
                } else {
                    if self.items.len() == ITEM_LIMIT {
                        self.items.pop_front();
                        self.truncated = true;
                    }
                    self.items.push_back(item.clone());
                }
            }
            ChatUpdate::TextDelta { item_id, append } => {
                let Some(item) = self
                    .items
                    .iter_mut()
                    .find(|entry| &entry.item_id == item_id)
                else {
                    return;
                };
                item.text.push_str(append);
            }
            ChatUpdate::ApprovalRequested { .. } | ChatUpdate::ApprovalResolved { .. } => {}
            _ => return,
        }
        self.publish(events, update);
    }

    fn publish(&mut self, events: &broadcast::Sender<LiveUpdate>, update: ChatUpdate) {
        self.notify(&update);
        let event = self
            .sequence
            .next_event(update)
            .expect("chat exhausted JSON-safe sequence numbers");
        let publication = Publication {
            position: event.position.clone(),
            frame: Arc::new(ServerFrame::Event {
                version: Version::V1,
                event,
            }),
        };
        if self.history.len() == REPLAY_LIMIT {
            self.history.pop_front();
        }
        self.history.push_back(publication.clone());
        let _ = events.send(LiveUpdate::Chat(publication));
    }

    fn notify(&mut self, update: &ChatUpdate) {
        if self.private_push.is_none() && self.push.is_none() {
            return;
        }
        let id = match update {
            ChatUpdate::TurnChanged { turn }
                if matches!(turn.status, TurnStatus::Completed | TurnStatus::Failed) =>
            {
                format!("turn:{}", turn.turn_id)
            }
            ChatUpdate::ApprovalRequested { approval } => format!("approval:{}", approval.approval_id),
            ChatUpdate::NativeInteractionChanged { interaction: Some(interaction) } => {
                let request = match &interaction.prompt {
                    NativeInteraction::Command { request, .. }
                    | NativeInteraction::McpElicitation { request, .. }
                    | NativeInteraction::Permissions { request, .. }
                    | NativeInteraction::ProjectChat { request, .. }
                    | NativeInteraction::Questions { request, .. } => request,
                };
                format!("native:{}:{request}", self.native_engine.as_deref().unwrap_or_default())
            }
            _ => return,
        };
        let private_sent = self.private_push.as_ref().is_some_and(|sender| sender.try_send(()).is_ok());
        if !self.notified.contains(&id) && (private_sent || self.push.is_some()) {
            if self.notified.len() >= REPLAY_LIMIT {
                self.notified.pop_front();
            }
            self.notified.push_back(id);
            if let Some(push) = &self.push {
                push.notify(&self.chat.title);
            }
        }
    }
}

fn fixture_chat(connection_check: bool) -> Chat {
    Chat {
        chat_id: CHAT_ID.into(),
        project_id: PROJECT_ID.into(),
        title: if connection_check {
            "Laptop connection check"
        } else {
            "Shared chat"
        }
        .into(),
        read_only: false,
        execution: None,
    }
}

fn chat_item(turn_id: &str, kind: ItemKind, text: String) -> Item {
    Item {
        item_id: Uuid::new_v4().to_string(),
        turn_id: turn_id.into(),
        kind,
        tool_call_id: None,
        text,
    }
}

fn chat_turn(turn_id: &str, status: TurnStatus) -> Turn {
    Turn {
        turn_id: turn_id.into(),
        status,
        message: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn socket_stops_the_exact_turn_while_an_ordinary_request_is_pending() {
        confirm_stop_bypasses_ordinary_request(Encoding::Json).await;
        confirm_stop_bypasses_ordinary_request(Encoding::Protobuf).await;
    }

    async fn confirm_stop_bypasses_ordinary_request(encoding: Encoding) {
        use futures_util::{SinkExt, StreamExt};
        use kraken::client_protocol::Request;
        use serde_json::{Value, json};
        use std::fs::{self, DirBuilder, OpenOptions};
        use std::io::Write;
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        use tokio_tungstenite::{connect_async, tungstenite::{Message as Frame, client::IntoClientRequest}};

        struct Scratch(PathBuf);
        impl Drop for Scratch {
            fn drop(&mut self) { let _ = fs::remove_dir_all(&self.0); }
        }
        let path = env::temp_dir().canonicalize().unwrap().join(format!("kraken-stop-{}", Uuid::new_v4()));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        let scratch = Scratch(path);
        let alpha = scratch.0.join("alpha");
        let beta = scratch.0.join("beta");
        fs::create_dir(&alpha).unwrap();
        fs::create_dir(&beta).unwrap();
        let catalog = scratch.0.join("catalog.json");
        let mut file = OpenOptions::new().create_new(true).write(true).mode(0o600).open(&catalog).unwrap();
        write!(file, "{}", json!({"projects": [
            {"id":"alpha", "title":"Alpha", "folder":alpha},
            {"id":"beta", "title":"Beta", "folder":beta}
        ]})).unwrap();
        let mut workspaces = WorkspaceChats::open(
            &catalog, &scratch.0.join("state"), None, None, None, None, None,
        ).await.unwrap();
        workspaces.desktop = Arc::new(DesktopClient::new(scratch.0.join("offline-owner.sock")).unwrap());
        let workspaces = Arc::new(workspaces);
        let installation_id = Uuid::new_v4();
        let alpha = &workspaces.store.entries()[0].chat.chat_id;
        let beta = &workspaces.store.entries()[1].chat.chat_id;
        let room = &workspaces.chats[alpha];
        room.state.lock().await.set_turn(&room.events, "turn-a", TurnStatus::Running);
        let held = workspaces.chats[beta].state.lock().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let token = "a".repeat(64);
        let app = App {
            origin: origin.parse().unwrap(),
            auth: Auth::DevelopmentKey(Sha256::digest(token.as_bytes()).into()),
            installation: Some(Installation { id: installation_id, name: "Fixture".into() }),
            connections: Arc::new(Semaphore::new(1)),
            leases: Default::default(),
            native_sign_in: Default::default(),
            conversations: Conversations::Workspaces(workspaces.clone()),
            audited: false,
            operations: Default::default(),
            push: None,
        };
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/ws", get(upgrade)).with_state(app)).await.unwrap();
        });
        let mut request = format!("{}/ws", origin.replace("http:", "ws:")).into_client_request().unwrap();
        request.headers_mut().insert("origin", origin.parse().unwrap());
        request.headers_mut().insert("sec-websocket-protocol",
            format!("{}, kraken.auth.{token}", encoding.protocol()).parse().unwrap());
        let (socket, _) = connect_async(request).await.unwrap();
        let (mut send, mut receive) = socket.split();
        let frame = |id: &str, command: Value| {
            let request = json!({"version": 1, "request_id": id, "command": command});
            match encoding {
                Encoding::Json => Frame::Text(request.to_string().into()),
                Encoding::Protobuf => {
                    let request: Request = serde_json::from_value(request).unwrap();
                    Frame::Binary(sync_proto::encode_request(&request).into())
                }
            }
        };
        let mut read = async || loop {
            let incoming = tokio::time::timeout(Duration::from_secs(2), receive.next()).await.unwrap().unwrap().unwrap();
            match incoming {
                Frame::Text(text) => break serde_json::from_str::<Value>(&text).unwrap(),
                Frame::Binary(bytes) => break serde_json::to_value(sync_proto::decode_server_frame(&bytes).unwrap()).unwrap(),
                _ => {}
            }
        };
        let viewer = Uuid::new_v4().simple().to_string().repeat(2);
        let public_id = format!("{:x}", Sha256::digest(viewer.as_bytes()));
        kraken::device_access::administer(&workspaces.devices, true, &[
            "approve".into(), public_id[..32].to_owned(), "Stop test".into(),
        ]).unwrap();
        send.send(frame("identify", json!({"type":"identify_frontend","identity":{"key":viewer,"name":"Stop test"}}))).await.unwrap();
        assert_eq!(read().await["result"]["type"], "accepted");
        send.send(frame("open", json!({"type":"open_chat","chat_id":alpha}))).await.unwrap();
        assert_eq!(read().await["result"]["type"], "opened");

        send.send(frame("slow", json!({"type":"list_models","chat_id":beta}))).await.unwrap();
        send.send(frame("installation", json!({"type":"describe_installation"}))).await.unwrap();
        let identity = read().await;
        assert_eq!(identity["request_id"], "installation");
        assert_eq!(identity["result"]["installation_id"], installation_id.to_string());
        send.send(frame("window", json!({"type":"operation_window"}))).await.unwrap();
        let response = read().await;
        assert_eq!(response["request_id"], "window");
        let operation = json!({
            "type":"execute_once", "window": response["result"]["window"],
            "operation_id": Uuid::new_v4().to_string(),
            "command":{"type":"stop","chat_id":alpha,"turn_id":"turn-a"}
        });
        send.send(frame("stop", operation.clone())).await.unwrap();
        let first = read().await;
        let second = read().await;
        let (response, event) = if first["type"] == "reply" { (first, second) } else { (second, first) };
        assert_eq!(response["request_id"], "stop");
        assert_eq!(response["result"]["type"], "accepted");
        assert_eq!(event["event"]["update"]["turn"]["status"], "stopped");

        room.state.lock().await.set_turn(&room.events, "turn-b", TurnStatus::Running);
        assert_eq!(read().await["event"]["update"]["turn"]["status"], "running");
        send.send(frame("retry", operation)).await.unwrap();
        assert_eq!(read().await["result"]["type"], "accepted");
        send.send(frame("stale", json!({"type":"stop","chat_id":alpha,"turn_id":"turn-a"}))).await.unwrap();
        assert_eq!(read().await["code"], "conflict");
        assert!(room.state.lock().await.is_running("turn-b"));

        if matches!(encoding, Encoding::Json) {
            assert!(room.events.send(LiveUpdate::SnapshotRequired).is_ok());
            assert_eq!(read().await["type"], "snapshot_required");
        }
        drop(held);
        assert_eq!(read().await["request_id"], "slow");
        if matches!(encoding, Encoding::Json) {
            drop(read);
            room.state.lock().await.set_turn(&room.events, "turn-c", TurnStatus::Running);
            assert!(tokio::time::timeout(Duration::from_millis(200), receive.next()).await.is_err(),
                "the completed request must not restore a subscription that needs a fresh snapshot");
        }
        server.abort();
    }

    #[tokio::test]
    async fn followup_waits_for_the_original_phone_turn_and_rejects_a_replacement() {
        const ENGINE: &str = "fixture-engine";
        const PUBLIC: &str = "fixture-public-turn";

        let room = Arc::new(ChatRoom::new(SharedChat::new(
            fixture_chat(false),
            StoredChat::default(),
        )));
        {
            let mut state = room.state.lock().await;
            state.native_engine = Some(ENGINE.into());
            state.native_submission = Some(NativeSubmission {
                id: PUBLIC.into(),
                engine: ENGINE.into(),
                since: Instant::now(),
                confirmed: false,
                observed_running: false,
                last_item: None,
            });
            state.set_turn(&room.events, PUBLIC, TurnStatus::Running);
            state.refresh_native_view(
                &room.events,
                Some((
                    ENGINE.into(),
                    DesktopView {
                        running: true,
                        turn_id: Some("starting-provider-turn".into()),
                        ..DesktopView::default()
                    },
                )),
                None,
            );
            assert!(
                state.native_turn.is_none(),
                "a running poll alone does not bind an unconfirmed send"
            );
        }
        let waiter = {
            let room = Arc::clone(&room);
            tokio::spawn(async move { wait_for_native_turn(&room.state, ENGINE, PUBLIC).await })
        };
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(!waiter.is_finished());
        {
            let mut state = room.state.lock().await;
            state.refresh_native_view(
                &room.events,
                Some((
                    ENGINE.into(),
                    DesktopView {
                        running: true,
                        turn_id: Some("provider-original".into()),
                        ..DesktopView::default()
                    },
                )),
                Some(Ok(Receipt::Accepted)),
            );
        }
        assert_eq!(waiter.await.unwrap().unwrap(), "provider-original");

        let replacement = {
            let mut state = room.state.lock().await;
            state.refresh_native_view(
                &room.events,
                Some((
                    ENGINE.into(),
                    DesktopView {
                        running: true,
                        turn_id: Some("provider-successor".into()),
                        ..DesktopView::default()
                    },
                )),
                None,
            );
            state.turn.as_ref().unwrap().turn_id.clone()
        };
        assert_ne!(replacement, PUBLIC);
        assert!(matches!(
            wait_for_native_turn(&room.state, ENGINE, PUBLIC).await,
            Err(TURN_GONE)
        ));
        assert_eq!(
            wait_for_native_turn(&room.state, ENGINE, &replacement)
                .await
                .unwrap(),
            "provider-successor"
        );
        assert!(matches!(
            wait_for_native_turn(&room.state, "other-engine", &replacement).await,
            Err(TURN_GONE)
        ));
    }

    #[test]
    fn native_catalog_applies_desktop_ids_and_efforts_for_each_original_provider() {
        let model = |id: &str, efforts: &[&str]| NativeModel {
            id: id.to_owned(),
            label: String::new(),
            efforts: efforts.iter().map(|effort| effort.to_string()).collect(),
        };
        let codex = native_model_choices(
            "openai/",
            vec![
                model("gpt-6.2-sol", &["low", "xhigh"]),
                model("gpt-5.6-luna", &["medium"]),
            ],
        );
        assert_eq!(codex.len(), 2);
        let selected = ModelSelection {
            model_id: "openai/gpt-6.2-sol".into(),
            effort: Some("xhigh".into()),
        };
        assert!(native_model_available(&codex, &selected));
        assert!(!native_model_available(
            &codex,
            &ModelSelection {
                effort: Some("medium".into()),
                ..selected
            }
        ));
        let claude = native_model_choices(
            "anthropic/",
            vec![model("claude/sonnet", &["high"]), model("opus", &["max"])],
        );
        assert_eq!(
            claude
                .iter()
                .map(|choice| choice.model_id.as_str())
                .collect::<Vec<_>>(),
            ["anthropic/sonnet", "anthropic/opus"]
        );
        assert!(!native_model_available(
            &claude,
            &ModelSelection {
                model_id: "openai/gpt-6.2-sol".into(),
                effort: None
            }
        ));
    }

    #[tokio::test]
    async fn native_room_replays_interaction_and_finishes_the_same_receipt() {
        let chat_id = "native:demo:claude:opaque";
        let native = room(chat_id, StoredChat::default());
        let mut state = native.state.lock().await;
        let id = submission_id(chat_id, "same-browser-request");
        assert_eq!(id, submission_id(chat_id, "same-browser-request"));
        assert_ne!(
            id,
            submission_id("native:other:claude:opaque", "same-browser-request")
        );
        assert!(Uuid::parse_str(&id).is_ok());
        state.set_turn(&native.events, &id, TurnStatus::Running);
        state.native_submission = Some(NativeSubmission {
            id: id.clone(),
            engine: "desktop-fixture".into(),
            since: Instant::now(),
            confirmed: false,
            observed_running: false,
            last_item: None,
        });
        let question = NativeInteraction::Command {
            request: 25,
            details: "Fixture permission".into(),
            command: None,
            choices: Default::default(),
        };
        state.refresh_native_view(
            &native.events,
            Some((
                "desktop-fixture".into(),
                DesktopView {
                    running: true,
                    turn_id: Some("provider-fixture-turn".into()),
                    interaction: Some(question.clone()),
                    plan: Some("Review the request".into()),
                    queue: Some(QueueView {
                        items: vec![kraken::client_protocol::QueueItem {
                            queue_id: "saved-queue-item".into(), preview: "Review next".into(),
                        }],
                        truncated: false,
                    }),
                    ..DesktopView::default()
                },
            )),
            Some(Ok(Receipt::Accepted)),
        );
        let position = state.sequence.position().clone();
        let (sync, _) = state.open(None, &position, true);
        let OpenSync::Snapshot(snapshot) = sync else {
            panic!("expected a snapshot");
        };
        assert_eq!(snapshot.native_interaction.map(|pending| pending.prompt), Some(question));
        assert_eq!(snapshot.plan.as_deref(), Some("Review the request"));
        assert_eq!(snapshot.queue[0].queue_id, "saved-queue-item");
        assert!(!snapshot.queue_truncated);
        assert_eq!(snapshot.turn.unwrap().turn_id, id);
        state.refresh_native_view(
            &native.events,
            Some((
                "desktop-fixture".into(),
                DesktopView {
                    outcome: Some("stopped".into()),
                    ..DesktopView::default()
                },
            )),
            None,
        );
        assert!(state.native_submission.is_none());
        assert!(state.native_interaction.is_none());
        assert_eq!(state.turn.as_ref().unwrap().status, TurnStatus::Stopped);
        assert_eq!(state.turn.as_ref().unwrap().turn_id, id);
        let (sync, replay) = state.open(Some(&position), state.sequence.position(), true);
        assert!(matches!(sync, OpenSync::Replay));
        assert_eq!(replay.len(), 4);
        assert!(replay.iter().any(|entry| matches!(&*entry.frame,
            ServerFrame::Event { event, .. } if matches!(event.update, ChatUpdate::PlanChanged { plan: None }))));
        assert!(replay.iter().any(|entry| matches!(&*entry.frame,
            ServerFrame::Event { event, .. } if matches!(&event.update, ChatUpdate::QueueChanged { queue, truncated: false } if queue.is_empty()))));
    }

    #[tokio::test]
    async fn native_approval_requires_a_durable_audit_before_dispatch() {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        let root = Path::new("/tmp").canonicalize().unwrap().join(Uuid::new_v4().to_string());
        std::fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        let catalog = root.join("catalog.json");
        std::fs::write(&catalog, serde_json::json!({
            "projects": [{"id":"fixture", "title":"Fixture", "folder":root}]
        }).to_string()).unwrap();
        std::fs::set_permissions(&catalog, std::fs::Permissions::from_mode(0o600)).unwrap();
        let audit = AuditLog::unwritable(std::fs::File::open(&catalog).unwrap());
        {
            let workspaces = WorkspaceChats::open(
                &catalog, &root.join("storage"), None, None, None, None, Some(audit),
            ).await.unwrap();
            let chat_id = "native:fixture:codex:example";
            let desktop = Arc::new(DesktopClient::new(root.join("owner-not-called.sock")).unwrap());
            let native = NativeRoom {
                room: ChatRoom::new(SharedChat::new(fixture_chat(false), StoredChat::default())),
                target: Target { workspace: root.clone(), thread: "fixture".into(), model_prefix: "" },
                source: Arc::new(std::sync::Mutex::new(None)),
                reserved_engine: None,
                scope: NativeScope {
                    chat_id: chat_id.into(), project_id: "fixture".into(), workspace: root.clone(), namespace: "fixture".into(),
                },
                desktop,
            };
            let pending = bind_native_interaction(NativeInteraction::Command {
                request: 1, details: "Fixture".into(), command: None, choices: Default::default(),
            });
            {
                let mut state = native.room.state.lock().await;
                state.native_engine = Some("fixture-owner".into());
                state.native_interaction = Some(pending.clone());
            }
            let actor = Actor {
                subject: "fixture-owner".into(), ip: "192.0.2.1".parse().unwrap(), client: Uuid::new_v4(), user_agent: None,
            };
            let result = workspaces.resolve_native(
                &native, 1, &pending.interaction_id, NativeDecision::Command { accepted: true }, Some(&actor),
            ).await;
            assert_eq!(result.unwrap_err(), (ErrorCode::Unavailable, "Kraken could not record this approval."));
            assert_eq!(native.room.state.lock().await.native_interaction.as_ref(), Some(&pending));
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn native_approval_identity_survives_polls_but_not_an_owner_generation_change() {
        let room = room("native:demo:codex:fixture", StoredChat::default());
        let mut state = room.state.try_lock().unwrap();
        let approval = NativeInteraction::Command {
            request: 1,
            details: "Fixture approval".into(),
            command: None,
            choices: Default::default(),
        };
        let publish = |state: &mut SharedChat, engine: &str| {
            state.refresh_native_view(&room.events, Some((engine.into(), DesktopView {
                running: true,
                turn_id: Some("fixture-turn".into()),
                interaction: Some(approval.clone()),
                ..DesktopView::default()
            })), None);
        };
        publish(&mut state, "first-owner");
        let old = state.native_interaction.clone().unwrap();
        publish(&mut state, "first-owner");
        assert_eq!(state.native_interaction.as_ref(), Some(&old));
        assert_eq!(state.check_native_interaction(1, &old.interaction_id), Ok(()));

        publish(&mut state, "replacement-owner");
        let current = state.native_interaction.clone().unwrap();
        assert_eq!(current.prompt, old.prompt);
        assert_ne!(current.interaction_id, old.interaction_id);
        assert_eq!(state.check_native_interaction(1, &old.interaction_id).unwrap_err().0, ErrorCode::Conflict);
        assert_eq!(state.check_native_interaction(1, "").unwrap_err().0, ErrorCode::Conflict);
        assert_eq!(state.native_interaction.as_ref(), Some(&current));
        assert_eq!(state.check_native_interaction(1, &current.interaction_id), Ok(()));
    }

    #[test]
    fn native_history_pages_show_saved_chats_before_the_preview() {
        let writable = fixture_chat(false);
        let archives = || {
            (0..=NATIVE_HISTORY_PAGE_SIZE)
                .map(|index| Chat {
                    chat_id: format!("native:fixture:codex:{index:064x}"),
                    project_id: writable.project_id.clone(),
                    title: "Saved chat".into(),
                    read_only: true,
                    execution: None,
                })
                .collect()
        };
        let Reply::Chats {
            chats,
            next_cursor: Some(cursor),
        } = chat_page(&writable, archives(), None).unwrap()
        else {
            panic!("expected the first archive page");
        };
        assert_eq!(chats.len(), NATIVE_HISTORY_PAGE_SIZE);
        assert!(
            chats
                .iter()
                .all(|chat| chat.chat_id != writable.chat_id && chat.read_only)
        );

        let Reply::Chats {
            chats,
            next_cursor: None,
        } = chat_page(&writable, archives(), Some(&cursor)).unwrap()
        else {
            panic!("expected the last archive page");
        };
        assert_eq!(chats.len(), 2);
        assert_ne!(chats[0].chat_id, cursor);
        assert_eq!(chats[1].chat_id, writable.chat_id);
        assert!(matches!(
            chat_page(&writable, archives(), Some("native:another:codex:hash")),
            Err(CHAT_NOT_FOUND)
        ));
    }

    fn room(id: &str, snapshot: StoredChat) -> ChatRoom {
        ChatRoom::new(SharedChat::new(
            Chat {
                chat_id: id.into(),
                project_id: format!("project-{id}"),
                title: id.into(),
                read_only: false,
                execution: None,
            },
            snapshot,
        ))
    }

    #[tokio::test]
    async fn switching_workspaces_replaces_the_live_subscription() {
        let alpha = room("alpha", StoredChat::default());
        let beta = room("beta", StoredChat::default());
        let mut subscription = None;
        let alpha_position = {
            let state = alpha.state.lock().await;
            alpha.open(&state, None, &mut subscription, true).unwrap();
            state.sequence.position().clone()
        };
        let mut beta_state = beta.state.lock().await;
        let (opened, _) = beta
            .open(&beta_state, Some(&alpha_position), &mut subscription, true)
            .unwrap();
        assert!(matches!(
            opened,
            Reply::Opened {
                sync: OpenSync::Snapshot(_),
                ..
            }
        ));

        alpha.state.lock().await.add_item(
            &alpha.events,
            "alpha-turn",
            ItemKind::User,
            "Private to alpha".into(),
        );
        assert!(matches!(
            subscription.as_mut().unwrap().receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
        beta_state.add_item(
            &beta.events,
            "beta-turn",
            ItemKind::User,
            "Visible on beta".into(),
        );
        let Some(LiveUpdate::Chat(publication)) = Subscription::receive(&mut subscription).await else {
            panic!("expected a subscribed chat update");
        };
        let ServerFrame::Event { event, .. } = publication.frame.as_ref() else {
            panic!("expected a chat event");
        };
        assert_eq!(event.chat_id, "beta");
        assert_eq!(
            event.position.stream_id,
            beta_state.sequence.position().stream_id
        );

        beta_state.reset_native_stream(&beta.events);
        assert!(matches!(
            Subscription::receive(&mut subscription).await,
            Some(LiveUpdate::SnapshotRequired)
        ));
        let (reopened, _) = beta
            .open(&beta_state, Some(&event.position), &mut subscription, true)
            .unwrap();
        assert!(matches!(reopened, Reply::Opened { sync: OpenSync::Snapshot(_), .. }));
        assert_ne!(event.position.stream_id, beta_state.sequence.position().stream_id);
    }

    #[tokio::test]
    async fn workspace_snapshot_limits_wire_size_without_discarding_saved_items() {
        let mut stored = StoredChat::default();
        for recent in 0..5 {
            let mut item = chat_item(
                &"t".repeat(128),
                ItemKind::Assistant,
                format!("{recent}{}", "á".repeat(12 * 1024 - 1)),
            );
            item.item_id = format!("{recent}{}", "i".repeat(127));
            stored.items.push_back(item);
        }
        let room = room("large", stored);
        let state = room.state.lock().await;
        let (result, _) = room.open(&state, None, &mut None, true).unwrap();
        let Reply::Opened {
            sync: OpenSync::Snapshot(snapshot),
            ..
        } = &result
        else {
            panic!("expected a workspace snapshot");
        };
        assert!(snapshot.transcript_truncated);
        assert_eq!(snapshot.items.len(), 2);
        assert_eq!(snapshot.items[0], state.items[3]);
        assert_eq!(snapshot.items[1], state.items[4]);
        assert_eq!(state.items.len(), 5);
        let frame = ServerFrame::Reply {
            version: Version::V1,
            request_id: "r".repeat(128),
            result,
        };
        assert!(sync_proto::encode_server_frame(&frame).len() <= FRAME_LIMIT);
    }
}
