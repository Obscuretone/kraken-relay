use kraken::client_protocol::{ChatVendor, GoalChange, GoalView, NativeDecision, NativeInteraction, NativeSkillAnswer, NativeSkillQuestion, QueueItem};
use kraken::communication_log::Context;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::Semaphore;
use super::remote_workspaces::LinkedOwner;
use kraken::desktop_bridge::{Operation, Reply};
use kraken::engine::{NativeHistoryPage, ThreadPage, ThreadQuery};

tokio::task_local! {
    pub(super) static FRONTEND: Option<kraken::chat_control::Identity>;
}

const IPC_BYTES: usize = 64 * 1024;
const IPC_TIMEOUT: Duration = Duration::from_secs(3);
const MODEL_TIMEOUT: Duration = Duration::from_secs(7);

pub(super) struct DesktopClient {
    endpoint: Endpoint,
    connections: Semaphore,
}

enum Endpoint {
    Local(PathBuf),
    Linked {
        workspace: PathBuf,
        owner: LinkedOwner,
        link: tokio::sync::OnceCell<kraken::owner_link::Link>,
    },
}

#[derive(Clone, PartialEq, Eq)]
pub(super) struct Target {
    pub(super) workspace: PathBuf,
    pub(super) thread: String,
    pub(super) model_prefix: &'static str,
}

#[derive(Default, Deserialize)]
pub(super) struct View {
    pub(super) running: bool,
    pub(super) turn_id: Option<String>,
    pub(super) interaction: Option<NativeInteraction>,
    pub(super) outcome: Option<String>,
    pub(super) plan: Option<String>,
    pub(super) queue: Option<QueueView>,
}

#[derive(Default, Deserialize, PartialEq, Eq)]
pub(super) struct QueueView {
    pub(super) items: Vec<QueueItem>,
    pub(super) truncated: bool,
}

#[derive(Deserialize)]
pub(super) struct NativeModel {
    pub(super) id: String,
    pub(super) label: String,
    pub(super) efforts: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Failure {
    Transport,
    InvalidRequest,
    WrongWorkspace,
    WrongProvider,
    Busy,
    Unavailable,
    EngineChanged,
    UnknownRequest,
    SkillReviewExpired,
    ChatControlDenied,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Receipt {
    Pending,
    Accepted,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum FollowupMode {
    Queue,
    Steer,
}

pub(super) struct Followup<'a> {
    pub(super) request_id: &'a str,
    pub(super) turn_id: &'a str,
    pub(super) text: &'a str,
    pub(super) attachments: &'a [PathBuf],
    pub(super) mode: FollowupMode,
}

#[derive(Serialize, PartialEq, Eq)]
pub(super) struct SkillDraft {
    pub(super) workspace: PathBuf,
    pub(super) thread: String,
    pub(super) text: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) attachments: Vec<PathBuf>,
    pub(super) operation: SkillOperation,
}

#[derive(Serialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum SkillOperation {
    Send { model: Option<String>, effort: Option<String> },
    Queue { turn: String },
    Steer { turn: String },
}

#[derive(Deserialize)]
pub(super) struct SkillReview {
    pub(super) token: String,
    pub(super) skills: Vec<NativeSkillQuestion>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum CreationReceipt {
    Pending,
    Created(String),
}

impl DesktopClient {
    pub(super) fn new(socket: PathBuf) -> io::Result<Self> {
        if !socket.is_absolute() || socket.file_name().is_none() {
            return Err(io::Error::other(
                "The desktop bridge needs an absolute socket path",
            ));
        }
        Ok(Self {
            endpoint: Endpoint::Local(socket),
            connections: Semaphore::new(8),
        })
    }

    pub(super) fn linked(workspace: PathBuf, owner: LinkedOwner) -> Self {
        Self {
            endpoint: Endpoint::Linked { workspace, owner, link: tokio::sync::OnceCell::new() },
            connections: Semaphore::new(8),
        }
    }

    pub(super) fn is_linked(&self) -> bool {
        matches!(self.endpoint, Endpoint::Linked { .. })
    }

    pub(super) async fn socket(&self) -> Result<PathBuf, Failure> {
        match &self.endpoint {
            Endpoint::Local(socket) => Ok(socket.clone()),
            Endpoint::Linked { owner, link, .. } => {
                let connection = link.get_or_try_init(|| async {
                    let owner = owner.clone();
                    tokio::task::spawn_blocking(move || {
                        let link = kraken::owner_link::Link::connect(&owner.pairing, None)
                            .map_err(|_| Failure::Transport)?;
                        if link.installation_id() != owner.installation_id {
                            return Err(Failure::WrongWorkspace);
                        }
                        Ok(link)
                    }).await.map_err(|_| Failure::Transport)?
                }).await?;
                Ok(connection.socket().to_owned())
            }
        }
    }

    pub(super) async fn hello(&self) -> Result<String, Failure> {
        let operation = match &self.endpoint {
            Endpoint::Local(_) => json!({ "type": "hello" }),
            Endpoint::Linked { workspace, .. } => json!({ "type": "owner_hello", "workspace": workspace }),
        };
        let reply = self.call(operation).await?;
        if reply["type"] != "hello" {
            return Err(Failure::Transport);
        }
        reply["engine"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 128 && !id.chars().any(char::is_control))
            .map(str::to_owned)
            .ok_or(Failure::Transport)
    }

    pub(super) async fn catalog(&self, engine: &str, query: ThreadQuery) -> Result<ThreadPage, Failure> {
        let reply = self.call_with_timeout(json!({
            "type": "catalog", "engine": engine, "query": query,
        }), MODEL_TIMEOUT).await?;
        if reply["type"] != "catalog" { return Err(Failure::Transport); }
        serde_json::from_value(reply["page"].clone()).map_err(|_| Failure::Transport)
    }

    pub(super) async fn history(
        &self, engine: &str, target: &Target, cursor: Option<String>,
    ) -> Result<NativeHistoryPage, Failure> {
        let socket = self.socket().await?;
        let operation = Operation::History {
            engine: engine.to_owned(), thread: target.thread.clone(), workspace: target.workspace.clone(), cursor,
        };
        let _permit = self.connections.acquire().await.map_err(|_| Failure::Transport)?;
        match tokio::task::spawn_blocking(move || kraken::desktop_bridge::call(&socket, operation))
            .await.map_err(|_| Failure::Transport)?.map_err(|_| Failure::Transport)?
        {
            Reply::History { page } => Ok(page),
            Reply::WrongWorkspace => Err(Failure::WrongWorkspace),
            Reply::EngineChanged => Err(Failure::EngineChanged),
            _ => Err(Failure::Unavailable),
        }
    }

    pub(super) async fn inspect(&self, engine: &str, target: &Target) -> Result<View, Failure> {
        let reply = self
            .call(target_operation("inspect", engine, target))
            .await?;
        if reply["type"] != "native_view" {
            return Err(Failure::Transport);
        }
        serde_json::from_value(reply["view"].clone()).map_err(|_| Failure::Transport)
    }

    pub(super) async fn control(&self, engine: &str, target: &Target, name: &str, change: kraken::chat_control::Change) -> Result<kraken::chat_control::Status, Failure> {
        let mut operation = target_operation("chat_control", engine, target);
        operation["name"] = json!(name);
        operation["change"] = json!(change);
        let reply = self.call(operation).await?;
        if reply["type"] != "chat_control" { return Err(Failure::Transport); }
        serde_json::from_value(reply["status"].clone()).map_err(|_| Failure::Transport)
    }

    pub(super) async fn check_control(&self, engine: &str, target: &Target) -> Result<(), Failure> {
        let reply = self.call(target_operation("check_chat_control", engine, target)).await?;
        if reply["type"] == "accepted" { Ok(()) } else { Err(Failure::Transport) }
    }

    pub(super) async fn goal(
        &self,
        engine: &str,
        target: &Target,
        change: Option<GoalChange>,
    ) -> Result<Option<GoalView>, Failure> {
        let mut operation = target_operation("goal", engine, target);
        operation["change"] = json!(change);
        let reply = self.call_with_timeout(operation, MODEL_TIMEOUT).await?;
        if reply["type"] != "goal" {
            return Err(Failure::Transport);
        }
        serde_json::from_value(reply["goal"].clone()).map_err(|_| Failure::Transport)
    }

    pub(super) async fn models(
        &self,
        engine: &str,
        target: &Target,
    ) -> Result<(Vec<NativeModel>, bool), Failure> {
        self.model_reply(target_operation("models", engine, target))
            .await
    }

    pub(super) async fn models_for_provider(
        &self,
        engine: &str,
        workspace: &Path,
        vendor: ChatVendor,
    ) -> Result<(Vec<NativeModel>, bool), Failure> {
        self.model_reply(json!({
            "type": "models_for_provider", "engine": engine, "workspace": workspace,
            "vendor": vendor,
        }))
        .await
    }

    async fn model_reply(&self, operation: Value) -> Result<(Vec<NativeModel>, bool), Failure> {
        let reply = self.call_with_timeout(operation, MODEL_TIMEOUT).await?;
        if reply["type"] != "models" {
            return Err(Failure::Transport);
        }
        let models = serde_json::from_value(reply["models"].clone()).map_err(|_| Failure::Transport)?;
        Ok((models, reply["incomplete"].as_bool().unwrap_or(false)))
    }

    pub(super) async fn create(
        &self,
        engine: &str,
        request_id: &str,
        workspace: &Path,
        vendor: ChatVendor,
    ) -> Result<CreationReceipt, Failure> {
        let reply = self
            .call(json!({
                "type": "create", "engine": engine, "request_id": request_id,
                "workspace": workspace, "vendor": vendor,
            }))
            .await?;
        creation_receipt(&reply)
    }

    pub(super) async fn creation_receipt(
        &self,
        engine: &str,
        request_id: &str,
    ) -> Result<CreationReceipt, Failure> {
        creation_receipt(&self.receipt_reply(engine, request_id).await?)
    }

    pub(super) async fn submit(
        &self,
        engine: &str,
        target: &Target,
        request_id: &str,
        text: &str,
        model: Option<&str>,
        effort: Option<&str>,
        attachments: &[PathBuf],
    ) -> Result<Receipt, Failure> {
        let mut operation = json!({
                "type":"submit", "engine": engine, "submission":{
                    "request_id":request_id, "workspace":target.workspace,
                    "thread":target.thread, "text":text, "model":model, "effort":effort,
                }
            });
        if !attachments.is_empty() {
            operation["type"] = json!("submit_prompt");
            operation["attachments"] = json!(attachments);
        }
        let reply = self.call(operation).await?;
        receipt(&reply)
    }

    pub(super) async fn receipt(&self, engine: &str, request_id: &str) -> Result<Receipt, Failure> {
        receipt(&self.receipt_reply(engine, request_id).await?)
    }

    async fn receipt_reply(&self, engine: &str, request_id: &str) -> Result<Value, Failure> {
        self.call(json!({
            "type":"receipt", "engine":engine, "request_id":request_id,
        }))
        .await
    }

    pub(super) async fn followup(
        &self,
        engine: &str,
        target: &Target,
        request: Followup<'_>,
    ) -> Result<Receipt, Failure> {
        let mut operation = target_operation("followup", engine, target);
        operation["request_id"] = json!(request.request_id);
        operation["turn_id"] = json!(request.turn_id);
        operation["text"] = json!(request.text);
        operation["mode"] = json!(request.mode);
        if !request.attachments.is_empty() {
            operation["attachments"] = json!(request.attachments);
        }
        receipt(&self.call(operation).await?)
    }

    pub(super) async fn review_skills(
        &self, engine: &str, viewer: &str, draft: &SkillDraft,
    ) -> Result<Option<SkillReview>, Failure> {
        let reply = self.call_with_timeout(json!({
            "type":"review_native_skills", "engine":engine, "viewer":viewer, "draft":draft,
        }), Duration::from_secs(10)).await?;
        if reply["type"] != "native_skill_review" || reply.get("review").is_none() {
            return Err(Failure::Transport);
        }
        serde_json::from_value(reply["review"].clone()).map_err(|_| Failure::Transport)
    }

    pub(super) async fn submit_reviewed_skills(
        &self, engine: &str, viewer: &str, token: &str, request_id: &str,
        draft: &SkillDraft, answers: &[NativeSkillAnswer],
    ) -> Result<Receipt, Failure> {
        receipt(&self.call(json!({
            "type":"submit_reviewed_native_skills", "engine":engine, "viewer":viewer,
            "token":token, "request_id":request_id, "draft":draft, "answers":answers,
        })).await?)
    }

    pub(super) async fn stop(
        &self,
        engine: &str,
        target: &Target,
        request_id: &str,
        turn_id: &str,
    ) -> Result<Receipt, Failure> {
        let mut operation = target_operation("stop", engine, target);
        operation["request_id"] = json!(request_id);
        operation["turn_id"] = json!(turn_id);
        receipt(&self.call(operation).await?)
    }

    pub(super) async fn confirm_receipt(
        &self,
        engine: &str,
        request_id: &str,
        mut result: Result<Receipt, Failure>,
    ) -> Result<(), Failure> {
        loop {
            match result {
                Ok(Receipt::Accepted) => return Ok(()),
                Ok(Receipt::Pending) | Err(Failure::Transport) => {}
                Err(error) => return Err(error),
            }
            tokio::time::sleep(Duration::from_millis(120)).await;
            result = self.receipt(engine, request_id).await;
        }
    }

    pub(super) async fn resolve(
        &self,
        engine: &str,
        target: &Target,
        request: u64,
        decision: NativeDecision,
    ) -> Result<(), Failure> {
        let mut operation = target_operation("resolve", engine, target);
        operation["request"] = json!(request);
        operation["decision"] = json!(decision);
        self.accept(operation).await
    }

    async fn accept(&self, operation: Value) -> Result<(), Failure> {
        let reply = self.call(operation).await?;
        if receipt(&reply)? == Receipt::Accepted {
            Ok(())
        } else {
            Err(Failure::Transport)
        }
    }

    async fn call(&self, operation: Value) -> Result<Value, Failure> {
        self.call_with_timeout(operation, IPC_TIMEOUT).await
    }

    async fn call_with_timeout(
        &self,
        operation: Value,
        timeout: Duration,
    ) -> Result<Value, Failure> {
        let context = Context::owner_request(&operation);
        let key = FRONTEND.try_with(|slot| slot.as_ref().map(|frontend| frontend.key.clone())).ok().flatten();
        let operation = match key {
            Some(key) => json!({"type":"from_frontend","key":key,"command":operation}),
            None => operation,
        };
        let payload = serde_json::to_vec(&json!({"version":1,"operation":operation}))
            .map_err(|_| Failure::InvalidRequest)?;
        if payload.len() >= IPC_BYTES {
            return Err(Failure::InvalidRequest);
        }
        let path = self.socket().await.inspect_err(|_| context.record("gateway_owner_ipc", "connect", "owner_route_failed"))?;
        let transaction = async {
            let _permit = self.connections.acquire().await.map_err(io::Error::other)?;
            let socket_path = path.clone();
            tokio::task::spawn_blocking(move || validate_socket(&socket_path)).await??;
            let mut socket = UnixStream::connect(path).await?;
            if socket.peer_cred()?.uid() != owner() {
                return Err(io::Error::new(io::ErrorKind::PermissionDenied,
                    "The desktop bridge belongs to a different user",
                ));
            }
            socket.write_all(&payload).await?;
            socket.write_all(b"\n").await?;
            let mut line = Vec::new();
            let size = BufReader::new(socket)
                .take(IPC_BYTES as u64 + 1)
                .read_until(b'\n', &mut line)
                .await?;
            if size == 0 || size > IPC_BYTES || line.last() != Some(&b'\n') {
                return Err(io::Error::new(io::ErrorKind::InvalidData,
                    "The desktop bridge returned an invalid frame",
                ));
            }
            serde_json::from_slice::<Value>(&line).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
        };
        let reply = tokio::time::timeout(timeout, transaction)
            .await
            .map_err(|_| {
                context.record("gateway_owner_ipc", "request", "timeout");
                Failure::Transport
            })?
            .map_err(|error| {
                context.error("gateway_owner_ipc", "request", &error);
                Failure::Transport
            })?;
        let tag = reply["type"].as_str().ok_or_else(|| {
            context.record("gateway_owner_ipc", "reply", "invalid_data");
            Failure::Transport
        })?;
        if tag == "owner_link_failed" {
            context.record("gateway_owner_ipc", "reply", "owner_link_failed");
        }
        let error = if tag == "error" {
            reply["code"].as_str().unwrap_or("unavailable")
        } else {
            tag
        };
        let result = match error {
            "invalid_request" => Err(Failure::InvalidRequest),
            "wrong_workspace" => Err(Failure::WrongWorkspace),
            "wrong_provider" => Err(Failure::WrongProvider),
            "busy" => Err(Failure::Busy),
            "unavailable" => Err(Failure::Unavailable),
            "engine_changed" => Err(Failure::EngineChanged),
            "unknown_request" => Err(Failure::UnknownRequest),
            "skill_review_expired" => Err(Failure::SkillReviewExpired),
            "chat_control_denied" => Err(Failure::ChatControlDenied),
            _ if tag == "error" => Err(Failure::Unavailable),
            _ => Ok(reply),
        };
        if let Err(failure) = result {
            let reason = match failure {
                Failure::Transport => "transport",
                Failure::InvalidRequest => "invalid_request",
                Failure::WrongWorkspace => "wrong_workspace",
                Failure::WrongProvider => "wrong_provider",
                Failure::Busy => "busy",
                Failure::Unavailable => "unavailable",
                Failure::EngineChanged => "owner_changed",
                Failure::UnknownRequest => "unknown_request",
                Failure::SkillReviewExpired => "skill_review_expired",
                Failure::ChatControlDenied => "chat_control_denied",
            };
            context.record("gateway_owner_ipc", "reply", reason);
        }
        result
    }
}

fn target_operation(operation: &str, engine: &str, target: &Target) -> Value {
    json!({"type":operation,"engine":engine,"thread":target.thread,"workspace":target.workspace})
}

fn receipt(reply: &Value) -> Result<Receipt, Failure> {
    match reply["type"].as_str() {
        Some("pending") => Ok(Receipt::Pending),
        Some("accepted") => Ok(Receipt::Accepted),
        _ => Err(Failure::Transport),
    }
}

fn creation_receipt(reply: &Value) -> Result<CreationReceipt, Failure> {
    match reply["type"].as_str() {
        Some("pending") => Ok(CreationReceipt::Pending),
        Some("created") => reply["thread"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 128 && !id.chars().any(char::is_control))
            .map(|id| CreationReceipt::Created(id.to_owned()))
            .ok_or(Failure::Transport),
        _ => Err(Failure::Transport),
    }
}

fn owner() -> u32 {
    unsafe { libc::geteuid() }
}

fn validate_socket(socket: &Path) -> io::Result<()> {
    let parent = socket
        .parent()
        .ok_or_else(|| io::Error::other("No desktop bridge directory"))?;
    let directory = parent.symlink_metadata()?;
    let endpoint = socket.symlink_metadata()?;
    if !directory.is_dir()
        || parent.canonicalize()? != parent
        || directory.uid() != owner()
        || directory.mode() & 0o077 != 0
        || !endpoint.file_type().is_socket()
        || endpoint.uid() != owner()
        || endpoint.mode() & 0o077 != 0
        || endpoint.nlink() != 1
    {
        return Err(io::Error::other("The desktop bridge is not owner-private"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, DirBuilder, Permissions};
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    use tokio::net::UnixListener;

    struct SocketDirectory(PathBuf);

    impl Drop for SocketDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn private_bridge_routes_a_single_submit_then_its_receipt_and_interactions()
    -> io::Result<()> {
        let directory = SocketDirectory(
            Path::new("/tmp")
                .canonicalize()?
                .join(format!("kc-{}", uuid::Uuid::new_v4())),
        );
        DirBuilder::new().mode(0o700).create(&directory.0)?;
        let socket = directory.0.join("engine.sock");
        let listener = UnixListener::bind(&socket)?;
        fs::set_permissions(&socket, Permissions::from_mode(0o600))?;
        let target = Target {
            workspace: PathBuf::from("/synthetic/Mac Workspace"),
            thread: "claude-disposable".into(),
            model_prefix: "anthropic/",
        };
        let commands = [
            (
                json!({"type":"hello"}),
                json!({"type":"hello","engine":"engine-1"}),
            ),
            (
                json!({"type":"inspect","engine":"engine-1","thread":target.thread,"workspace":target.workspace}),
                json!({"type":"native_view","view":{"running":true,"turn_id":"provider-fixture-turn","interaction":{"type":"command","request":7,"details":"Fixture request","command":"pwd"},"outcome":null}}),
            ),
            (
                json!({"type":"models","engine":"engine-1","thread":target.thread,"workspace":target.workspace}),
                json!({"type":"models","models":[{"id":"claude/sonnet","label":"Sonnet","efforts":["medium","high"]}]}),
            ),
            (
                json!({"type":"models_for_provider","engine":"engine-1","workspace":target.workspace,"vendor":"openai"}),
                json!({"type":"models","incomplete":true,"models":[{"id":"gpt-fixture","label":"Fixture","efforts":["high"]}]}),
            ),
            (
                json!({"type":"create","engine":"engine-1","request_id":"creation-fixture","workspace":target.workspace,"vendor":"openai"}),
                json!({"type":"pending"}),
            ),
            (
                json!({"type":"receipt","engine":"engine-1","request_id":"creation-fixture"}),
                json!({"type":"created","thread":"original-fixture"}),
            ),
            (
                json!({"type":"submit","engine":"engine-1","submission":{"request_id":"delivery-id","workspace":target.workspace,"thread":target.thread,"text":"Synthetic turn","model":"claude/sonnet","effort":"medium"}}),
                json!({"type":"pending"}),
            ),
            (
                json!({"type":"receipt","engine":"engine-1","request_id":"delivery-id"}),
                json!({"type":"accepted"}),
            ),
            (
                json!({"type":"resolve","engine":"engine-1","thread":target.thread,"workspace":target.workspace,"request":7,"decision":{"type":"command","accepted":false}}),
                json!({"type":"accepted"}),
            ),
            (
                json!({"type":"followup","engine":"engine-1","thread":target.thread,"workspace":target.workspace,"request_id":"queued-fixture","turn_id":"provider-fixture-turn","text":"Synthetic queue","mode":"queue"}),
                json!({"type":"pending"}),
            ),
            (
                json!({"type":"receipt","engine":"engine-1","request_id":"queued-fixture"}),
                json!({"type":"accepted"}),
            ),
            (
                json!({"type":"followup","engine":"engine-1","thread":target.thread,"workspace":target.workspace,"request_id":"steer-fixture","turn_id":"provider-fixture-turn","text":"Synthetic steer","mode":"steer"}),
                json!({"type":"accepted"}),
            ),
            (
                json!({"type":"stop","engine":"engine-1","thread":target.thread,"workspace":target.workspace,"request_id":"stop-fixture","turn_id":"provider-fixture-turn"}),
                json!({"type":"pending"}),
            ),
            (
                json!({"type":"receipt","engine":"engine-1","request_id":"stop-fixture"}),
                json!({"type":"accepted"}),
            ),
        ];
        let server = tokio::spawn(async move {
            for (expected, result) in commands {
                let (socket, _) = listener.accept().await?;
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                socket.read_line(&mut line).await?;
                let actual: Value = serde_json::from_str(&line)?;
                assert_eq!(actual, json!({"version":1,"operation":expected}));
                let mut bytes = serde_json::to_vec(&result)?;
                bytes.push(b'\n');
                socket.get_mut().write_all(&bytes).await?;
            }
            Ok::<_, io::Error>(())
        });
        let client = DesktopClient::new(socket.clone())?;
        fs::set_permissions(&socket, Permissions::from_mode(0o660))?;
        assert_eq!(client.hello().await, Err(Failure::Transport));
        fs::set_permissions(&socket, Permissions::from_mode(0o600))?;
        let engine = client.hello().await.unwrap();
        let view = client.inspect(&engine, &target).await.unwrap();
        assert!(view.running);
        assert!(matches!(
            view.interaction,
            Some(NativeInteraction::Command { request: 7, .. })
        ));
        let (models, incomplete) = client.models(&engine, &target).await.unwrap();
        assert_eq!(models[0].id, "claude/sonnet");
        assert_eq!(models[0].efforts, ["medium", "high"]);
        assert!(!incomplete);
        let (models, incomplete) = client.models_for_provider(&engine, &target.workspace, ChatVendor::OpenAi)
            .await.unwrap();
        assert_eq!(models[0].id, "gpt-fixture");
        assert!(incomplete);
        assert_eq!(
            client
                .create(
                    &engine,
                    "creation-fixture",
                    &target.workspace,
                    ChatVendor::OpenAi
                )
                .await,
            Ok(CreationReceipt::Pending)
        );
        assert_eq!(
            client.creation_receipt(&engine, "creation-fixture").await,
            Ok(CreationReceipt::Created("original-fixture".into()))
        );
        assert!(
            client
                .submit(
                    &engine,
                    &target,
                    "delivery-id",
                    "Synthetic turn",
                    Some("claude/sonnet"),
                    Some("medium"),
                    &[],
                )
                .await
                .unwrap()
                == Receipt::Pending
        );
        assert!(client.receipt(&engine, "delivery-id").await.unwrap() == Receipt::Accepted);
        client
            .resolve(
                &engine,
                &target,
                7,
                NativeDecision::Command { accepted: false },
            )
            .await
            .unwrap();
        let turn_id = view.turn_id.as_deref().unwrap();
        assert!(
            client
                .followup(
                    &engine,
                    &target,
                    Followup {
                        request_id: "queued-fixture",
                        turn_id,
                        text: "Synthetic queue",
                        attachments: &[],
                        mode: FollowupMode::Queue,
                    }
                )
                .await
                .unwrap()
                == Receipt::Pending
        );
        assert!(client.receipt(&engine, "queued-fixture").await.unwrap() == Receipt::Accepted);
        assert!(
            client
                .followup(
                    &engine,
                    &target,
                    Followup {
                        request_id: "steer-fixture",
                        turn_id,
                        text: "Synthetic steer",
                        attachments: &[],
                        mode: FollowupMode::Steer,
                    }
                )
                .await
                .unwrap()
                == Receipt::Accepted
        );
        let stop = client.stop(&engine, &target, "stop-fixture", turn_id).await;
        assert!(matches!(stop, Ok(Receipt::Pending)));
        client.confirm_receipt(&engine, "stop-fixture", stop).await.unwrap();
        server.await??;
        Ok(())
    }
}
