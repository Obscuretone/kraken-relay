use super::*;
use kraken::chat_control::Identity;
use kraken::client_protocol::ChatMoveReview;
use kraken::codex_handoff_store::Transfer;
use kraken::desktop_bridge::{chat_handoff, workspace_transfer::Owner};
use serde::{Deserialize, Serialize};

const MOVE_UNAVAILABLE: CommandError = (
    ErrorCode::Unavailable,
    "The workspace owner could not prepare this move.",
);
const MOVE_CHANGED: CommandError = (
    ErrorCode::Conflict,
    "The chat changed. Review the move again.",
);
const MOVE_PENDING: CommandError = (
    ErrorCode::OutcomeUnknown,
    "The move is pending. Reopen this chat and choose Finish Move.",
);

pub(super) struct ChatMoves {
    local_handoff: Option<PathBuf>,
    writing: Arc<Mutex<()>>,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Reviewed,
    Confirming,
    Published,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Journal {
    source_project: String,
    source_chat: String,
    destination_project: String,
    transfer: Transfer,
    review: ChatMoveReview,
    phase: Phase,
}

impl Journal {
    fn matches(&self, room: &NativeRoom) -> bool {
        self.source_project == room.scope.project_id
            && self.source_chat == room.scope.chat_id
            && self.transfer.source_workspace == room.target.workspace
            && self.transfer.thread == room.target.thread
    }

    fn staged(&self) -> chat_handoff::StagedChat {
        chat_handoff::StagedChat {
            transfer: self.transfer.clone(),
            checkpoints: self.review.checkpoints,
            images: self.review.images,
            bytes: self.review.bytes,
        }
    }
}

struct Endpoint {
    socket: PathBuf,
    workspace: PathBuf,
    identity: String,
}

impl Endpoint {
    fn epoch(&self) -> io::Result<String> {
        chat_handoff::epoch(&self.socket, &self.workspace)
    }

    fn owner<'a>(&'a self, engine: &'a str) -> Owner<'a> {
        Owner {
            socket: &self.socket,
            workspace: &self.workspace,
            engine,
        }
    }
}

impl ChatMoves {
    pub(super) fn new() -> io::Result<Self> {
        let local_handoff = env::var_os("KRAKEN_SYNC_LOCAL_HANDOFF_SOCKET").map(PathBuf::from);
        if local_handoff
            .as_ref()
            .is_some_and(|socket| !socket.is_absolute() || socket.file_name().is_none())
        {
            return Err(io::Error::other(
                "The local chat handoff bridge needs an absolute socket path.",
            ));
        }
        Ok(Self {
            local_handoff,
            writing: Arc::new(Mutex::new(())),
        })
    }
}

impl WorkspaceChats {
    fn move_pair(
        &self,
        source: &str,
        destination: &str,
    ) -> Option<(&remote_workspaces::Workspace, &remote_workspaces::Workspace)> {
        let origin = self.store.project(source)?;
        let target = self.store.project(destination)?;
        let installation = |project: &remote_workspaces::Workspace| {
            project
                .linked_owner
                .as_ref()
                .map(|link| link.installation_id.clone())
        };
        let (from, to) = (installation(origin), installation(target));
        (origin.history_folder().is_some()
            && target.history_folder().is_some()
            && from != to
            && (from.is_some() && to.is_some() || self.chat_moves.local_handoff.is_some()))
        .then_some((origin, target))
    }

    async fn move_endpoints(
        &self,
        source: &str,
        destination: &str,
    ) -> Result<(Endpoint, Endpoint), CommandError> {
        let (origin, target) = self.move_pair(source, destination).ok_or(CHAT_NOT_FOUND)?;
        let endpoint =
            async |workspace: &remote_workspaces::Workspace| -> Result<Endpoint, CommandError> {
                let id = &workspace.project.project_id;
                let (socket, identity) = match &workspace.linked_owner {
                    Some(owner) => (
                        self.desktop_for(id).socket().await.map_err(desktop_error)?,
                        owner.installation_id.clone(),
                    ),
                    None => {
                        let socket = self
                            .chat_moves
                            .local_handoff
                            .clone()
                            .ok_or(MOVE_UNAVAILABLE)?;
                        let identity = socket
                            .file_stem()
                            .and_then(|stem| stem.to_str())
                            .ok_or(MOVE_UNAVAILABLE)?
                            .to_owned();
                        (socket, identity)
                    }
                };
                Ok(Endpoint {
                    socket,
                    workspace: workspace.history_folder().ok_or(CHAT_NOT_FOUND)?.to_owned(),
                    identity,
                })
            };
        let (origin, target) = tokio::join!(endpoint(origin), endpoint(target));
        Ok((origin?, target?))
    }

    pub(super) async fn chat_move_targets(&self, room: &NativeRoom) -> Result<Reply, CommandError> {
        let journal = self.store.chat_move().map_err(|_| STORAGE_UNAVAILABLE)?;
        let state = room.room.state.lock().await;
        let mut projects = Vec::new();
        if native_history::execution_key_for_thread(&room.target.thread).is_some() && !state.chat.read_only {
            for entry in self.store.entries() {
                if self
                    .move_pair(&room.scope.project_id, &entry.project.project_id)
                    .is_some()
                {
                    projects.push(Project {
                        project_id: entry.project.project_id.clone(),
                        title: entry.project.title.clone(),
                    });
                }
            }
        }
        let pending = journal
            .filter(|entry| {
                entry.matches(room) && (entry.phase != Phase::Published || state.chat.read_only)
            })
            .map(|entry| entry.review);
        Ok(Reply::ChatMoveTargets { projects, pending })
    }

    pub(super) async fn review_chat_move(
        &self,
        room: &NativeRoom,
        destination: &str,
    ) -> Result<Reply, CommandError> {
        let frontend = frontend()?;
        let writing = self.chat_moves.writing.clone().lock_owned().await;
        if let Some(journal) = self.store.chat_move().map_err(|_| STORAGE_UNAVAILABLE)?
            && journal.phase != Phase::Published
        {
            if journal.matches(room) && journal.destination_project == destination {
                return Ok(Reply::ChatMoveReviewed {
                    review: journal.review,
                });
            }
            return Err((
                ErrorCode::Conflict,
                "Finish or cancel the other chat move first.",
            ));
        }
        let title = {
            let state = room.room.state.lock().await;
            if state.chat.read_only {
                return Err(NATIVE_CHAT_READ_ONLY);
            }
            if state.native_submission.is_some()
                || state
                    .turn
                    .as_ref()
                    .is_some_and(|turn| turn.status == TurnStatus::Running)
            {
                return Err((
                    ErrorCode::Conflict,
                    "Finish the current turn before moving this chat.",
                ));
            }
            state.chat.title.clone()
        };
        let source_project = room.scope.project_id.clone();
        let destination_project = destination.to_owned();
        let (origin, target) = self.move_endpoints(&source_project, destination).await?;
        let (source, destination) = self
            .move_pair(&source_project, destination)
            .ok_or(CHAT_NOT_FOUND)?;
        let source_label = format!("{} · {}", source.project.title, origin.workspace.display());
        let destination_label = format!(
            "{} · {}",
            destination.project.title,
            target.workspace.display()
        );
        let thread = room.target.thread.clone();
        let source_chat = room.scope.chat_id.clone();
        let store = Arc::clone(&self.store);
        let review = tokio::task::spawn_blocking(move || {
            let _writing = writing;
            let origin_epoch = origin.epoch().map_err(move_error)?;
            let target_epoch = target.epoch().map_err(move_error)?;
            let target_owner = target.owner(&target_epoch);
            let actor = chat_handoff::Controller {
                key: &frontend.key,
                name: &frontend.name,
            };
            let staged = chat_handoff::prepare_move(
                &origin.owner(&origin_epoch),
                &target_owner,
                &thread,
                &target.identity,
                Some(&actor),
                None,
            )
            .map_err(move_error)?;
            let review = ChatMoveReview {
                review_id: staged.transfer.id.clone(),
                title,
                source: source_label,
                destination: destination_label,
                provider: staged.transfer.provider.clone(),
                bytes: staged.bytes,
                checkpoints: staged.checkpoints,
                images: staged.images,
                confirmed: false,
            };
            let journal = Journal {
                source_project,
                source_chat,
                destination_project,
                transfer: staged.transfer.clone(),
                review: review.clone(),
                phase: Phase::Reviewed,
            };
            if store.save_chat_move(&journal).is_err() {
                if store.chat_move().is_ok_and(|entry| {
                    entry.is_none_or(|saved| saved.transfer.id != staged.transfer.id)
                }) {
                    let _ = chat_handoff::cancel(&target_owner, staged);
                }
                return Err(STORAGE_UNAVAILABLE);
            }
            Ok(review)
        })
        .await
        .map_err(|_| MOVE_UNAVAILABLE)??;
        Ok(Reply::ChatMoveReviewed { review })
    }

    pub(super) async fn confirm_chat_move(
        self: &Arc<Self>,
        room: Arc<NativeRoom>,
        review_id: String,
    ) -> Result<Reply, CommandError> {
        let frontend = frontend()?;
        let chats = Arc::clone(self);
        // A disconnected viewer can reopen the chat while publication finishes.
        tokio::spawn(async move { chats.publish_chat_move(&room, &review_id, frontend).await })
            .await
            .map_err(|_| MOVE_PENDING)?
    }

    async fn publish_chat_move(
        &self,
        room: &NativeRoom,
        review_id: &str,
        frontend: Identity,
    ) -> Result<Reply, CommandError> {
        let mut writing = self.chat_moves.writing.clone().lock_owned().await;
        let mut journal = self
            .store
            .chat_move()
            .map_err(|_| STORAGE_UNAVAILABLE)?
            .filter(|entry| entry.matches(room) && entry.review.review_id == review_id)
            .ok_or(MOVE_CHANGED)?;
        let publish = journal.phase != Phase::Published;
        if publish {
            let (origin, target) = self
                .move_endpoints(&journal.source_project, &journal.destination_project)
                .await?;
            if target.identity != journal.transfer.destination_owner
                || target.workspace != journal.transfer.destination_workspace
            {
                return Err(MOVE_CHANGED);
            }
            let store = Arc::clone(&self.store);
            (journal, writing) = tokio::task::spawn_blocking(move || {
                let origin_epoch = origin.epoch().map_err(move_error)?;
                let target_epoch = target.epoch().map_err(move_error)?;
                let source = origin.owner(&origin_epoch);
                let destination = target.owner(&target_epoch);
                if chat_handoff::move_needs_review(&source, &journal.transfer)
                    .map_err(move_error)?
                {
                    // A confirmed stage can only publish the matching signed release.
                    // Keep it at the owner and allow a new review when the source has changed.
                    if journal.phase == Phase::Reviewed {
                        chat_handoff::cancel(&destination, journal.staged()).map_err(move_error)?;
                    }
                    store.clear_chat_move().map_err(|_| STORAGE_UNAVAILABLE)?;
                    return Err(MOVE_CHANGED);
                }
                journal.phase = Phase::Confirming;
                journal.review.confirmed = true;
                store
                    .save_chat_move(&journal)
                    .map_err(|_| STORAGE_UNAVAILABLE)?;
                chat_handoff::finish_move(
                    &source,
                    &destination,
                    &journal.transfer,
                    Some(&frontend.key),
                )
                .map_err(|_| MOVE_PENDING)?;
                journal.phase = Phase::Published;
                store
                    .save_chat_move(&journal)
                    .map_err(|_| STORAGE_UNAVAILABLE)?;
                Ok((journal, writing))
            })
            .await
            .map_err(|_| MOVE_PENDING)??;
        }
        let vendor = if kraken::claude_store::is_thread(&journal.transfer.thread) {
            ChatVendor::Anthropic
        } else {
            ChatVendor::OpenAi
        };
        let (chat, _) = created_chat(
            &journal.destination_project,
            &journal.transfer.destination_workspace,
            vendor,
            &journal.transfer.thread,
        )
        .ok_or(MOVE_UNAVAILABLE)?;
        let execution_key = native_history::execution_key_for_thread(&journal.transfer.thread)
            .ok_or(MOVE_UNAVAILABLE)?;
        if publish {
            if let Some(history) = &self.native_history {
                history.invalidate_catalog(&chat.project_id);
            }
            {
                let mut state = room.room.state.lock().await;
                state.native_epoch = state.native_epoch.wrapping_add(1);
                state.native_engine = None;
                state.chat.read_only = true;
                let execution = kraken::client_protocol::ChatExecution {
                    key: execution_key.clone(),
                    state: kraken::engine::CodexCatalogHandoff::Released,
                };
                state.chat.execution = Some(execution.clone());
                state.publish(&room.room.events, kraken::client_protocol::ChatUpdate::ChatExecutionChanged {
                    read_only: true,
                    execution,
                });
            }
            let cached = self.native_rooms.lock().await.get(&chat.chat_id).cloned();
            if let Some(cached) = cached {
                let mut state = cached.room.state.lock().await;
                if state.chat.read_only {
                    let mut rooms = self.native_rooms.lock().await;
                    if rooms
                        .get(&chat.chat_id)
                        .is_some_and(|entry| Arc::ptr_eq(entry, &cached))
                    {
                        rooms.remove(&chat.chat_id);
                        state.reset_native_stream(&cached.room.events);
                    }
                }
            }
        }
        drop(writing);
        Ok(Reply::ChatMoved {
            chat_id: chat.chat_id,
            project_id: chat.project_id,
            execution_key,
        })
    }

    pub(super) async fn cancel_chat_move(
        &self,
        room: &NativeRoom,
        review_id: &str,
    ) -> Result<Reply, CommandError> {
        frontend()?;
        let writing = self.chat_moves.writing.clone().lock_owned().await;
        let Some(journal) = self.store.chat_move().map_err(|_| STORAGE_UNAVAILABLE)? else {
            return Ok(Reply::Accepted);
        };
        if !journal.matches(room) || journal.review.review_id != review_id {
            return Err(MOVE_CHANGED);
        }
        if journal.phase != Phase::Reviewed {
            return Err((
                ErrorCode::Conflict,
                "The move was already confirmed. Choose Finish Move.",
            ));
        }
        let (_, target) = self
            .move_endpoints(&journal.source_project, &journal.destination_project)
            .await?;
        if target.identity != journal.transfer.destination_owner
            || target.workspace != journal.transfer.destination_workspace
        {
            return Err(MOVE_CHANGED);
        }
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || {
            let _writing = writing;
            let epoch = target.epoch().map_err(move_error)?;
            chat_handoff::cancel(&target.owner(&epoch), journal.staged()).map_err(move_error)?;
            store.clear_chat_move().map_err(|_| STORAGE_UNAVAILABLE)
        })
        .await
        .map_err(|_| MOVE_UNAVAILABLE)??;
        Ok(Reply::Accepted)
    }
}

fn frontend() -> Result<Identity, CommandError> {
    desktop_client::FRONTEND
        .try_with(Clone::clone)
        .ok()
        .flatten()
        .ok_or(FRONTEND_ID_REQUIRED)
}

fn move_error(error: io::Error) -> CommandError {
    match error.kind() {
        io::ErrorKind::WouldBlock => (
            ErrorCode::Conflict,
            "Finish running or queued work before moving this chat.",
        ),
        io::ErrorKind::PermissionDenied => (
            ErrorCode::Unavailable,
            "The current owner could not authorize this chat move.",
        ),
        _ => MOVE_UNAVAILABLE,
    }
}
