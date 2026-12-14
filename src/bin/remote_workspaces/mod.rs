use kraken::client_protocol::{Chat, ChatVendor, Item, ItemKind, ModelSelection, Project, Turn};
use kraken::workspace_file::{FileReference, read_preview};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashSet, VecDeque};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};
use uuid::Uuid;

const MAX_WORKSPACES: usize = 16;
const MAX_CATALOG_BYTES: u64 = 64 * 1024;
const MAX_SHARED_FILES: usize = 4;
const MAX_SHARED_TEXT_BYTES: usize = 8 * 1024;
pub(super) const MAX_STORED_ITEMS: usize = 512;
pub(super) const MAX_STORED_TEXT_BYTES: usize = 2 * 1024 * 1024;
// JSON control escapes can take six bytes per byte of valid UTF-8 input.
const MAX_STATE_BYTES: u64 = 14 * 1024 * 1024;
const MAX_MODEL_BYTES: u64 = 4096;
pub(super) const MAX_NATIVE_CREATIONS: usize = 1024;
const MAX_NATIVE_CREATIONS_BYTES: u64 = 512 * 1024;

pub(super) struct WorkspaceStore {
    entries: Vec<Workspace>,
    state_dir: PathBuf,
    directory: File,
    _writer_lock: File,
}

pub(super) struct Workspace {
    pub(super) project: Project,
    pub(super) chat: Chat,
    folder: PathBuf,
    history_namespace: PathBuf,
    folder_id: String,
    native_history: bool,
    shared_files: Vec<String>,
    pub(super) linked_owner: Option<LinkedOwner>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LinkedOwner {
    pub(super) pairing: PathBuf,
    pub(super) installation_id: String,
}

#[derive(Serialize)]
pub(super) struct WorkspaceContext {
    path: String,
    text: String,
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredChat {
    pub(super) items: VecDeque<Item>,
    pub(super) turn: Option<Turn>,
    pub(super) truncated: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NativeCreation {
    pub(super) request_id: String,
    pub(super) engine: String,
    pub(super) vendor: ChatVendor,
    pub(super) thread: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Catalog {
    projects: Vec<WorkspaceConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceConfig {
    id: String,
    title: String,
    folder: PathBuf,
    #[serde(default)]
    shared_files: Vec<String>,
    #[serde(default)]
    native_history: bool,
    #[serde(default)]
    linked_owner: Option<LinkedOwner>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatFile<T> {
    version: u32,
    folder_id: String,
    snapshot: T,
}

impl WorkspaceStore {
    pub(super) fn open(catalog: &Path, state: &Path) -> io::Result<Self> {
        if !catalog.is_absolute() || !state.is_absolute() {
            return Err(invalid("Workspace catalog and state need absolute paths"));
        }
        let catalog: Catalog = serde_json::from_slice(&read_private(catalog, MAX_CATALOG_BYTES)?)
            .map_err(|_| invalid("Invalid workspace catalog"))?;
        if catalog.projects.is_empty() || catalog.projects.len() > MAX_WORKSPACES {
            return Err(invalid("Configure between 1 and 16 shared Mac workspaces"));
        }
        let mut ids = HashSet::new();
        let mut folders = HashSet::new();
        let mut entries = Vec::new();
        for config in catalog.projects {
            let workspace = Workspace::new(config)?;
            let route = workspace.linked_owner.as_ref().map(|owner| owner.installation_id.clone());
            if !ids.insert(workspace.project.project_id.clone())
                || !folders.insert((route, workspace.folder.clone()))
            {
                return Err(invalid("Workspace IDs and folders must be unique"));
            }
            entries.push(workspace);
        }

        match fs::DirBuilder::new().mode(0o700).create(state) {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(error),
        }
        let directory = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(state)?;
        let metadata = directory.metadata()?;
        if metadata.uid() != owner() || metadata.mode() & 0o777 != 0o700 {
            return Err(invalid(
                "Workspace state directory must be owner-only (0700)",
            ));
        }
        let state_dir = state.canonicalize()?;
        let writer_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(state_dir.join(".writer.lock"))?;
        check_owner_file(&writer_lock)?;
        // Keep the descriptor open for the store's entire lifetime.
        if unsafe { libc::flock(writer_lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::other("Workspace state already has a writer"));
        }
        Ok(Self {
            entries,
            state_dir,
            directory,
            _writer_lock: writer_lock,
        })
    }

    pub(super) fn entries(&self) -> &[Workspace] {
        &self.entries
    }

    pub(super) fn project(&self, project_id: &str) -> Option<&Workspace> {
        self.entries
            .iter()
            .find(|entry| entry.project.project_id == project_id)
    }

    pub(super) fn context_for_chat(&self, chat_id: &str) -> io::Result<Vec<WorkspaceContext>> {
        let workspace = self.workspace(chat_id)?;
        if workspace.linked_owner.is_some() {
            return Err(invalid("Linked workspaces serve their chat context from their owner"));
        }
        if workspace.folder.canonicalize()? != workspace.folder || !workspace.folder.is_dir() {
            return Err(invalid("The shared workspace folder changed"));
        }
        let mut remaining = MAX_SHARED_TEXT_BYTES;
        let mut context = Vec::new();
        for relative in &workspace.shared_files {
            let relative_path = Path::new(relative);
            let target = workspace.folder.join(relative_path);
            if target.canonicalize()? != target {
                return Err(invalid("Shared workspace files cannot use symlinks"));
            }
            let preview = read_preview(
                &workspace.folder,
                FileReference {
                    path: relative_path.to_owned(),
                    line: None,
                },
            )?;
            if preview.path != relative_path || preview.truncated || preview.text.len() > remaining
            {
                return Err(invalid("Shared workspace text exceeds its bounds"));
            }
            remaining -= preview.text.len();
            context.push(WorkspaceContext {
                path: relative.clone(),
                text: preview.text,
            });
        }
        Ok(context)
    }

    pub(super) fn restore_chat(&self, chat_id: &str) -> io::Result<StoredChat> {
        let workspace = self.workspace(chat_id)?;
        let filename = self.chat_path(workspace);
        match read_private(&filename, MAX_STATE_BYTES) {
            Ok(data) => {
                let record: ChatFile<StoredChat> = serde_json::from_slice(&data)
                    .map_err(|_| invalid("Stored workspace chat is invalid"))?;
                if record.version != 1 || record.folder_id != workspace.folder_id {
                    return Err(invalid("Stored chat belongs to a different workspace"));
                }
                validate_chat(&record.snapshot)?;
                Ok(record.snapshot)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(StoredChat::default()),
            Err(error) => Err(error),
        }
    }

    pub(super) fn save_chat(&self, chat_id: &str, snapshot: &StoredChat) -> io::Result<()> {
        validate_chat(snapshot)?;
        let workspace = self.workspace(chat_id)?;
        let target = self.chat_path(workspace);
        self.save_record(&target, workspace, snapshot, MAX_STATE_BYTES)
    }

    pub(super) fn restore_model(&self, chat_id: &str) -> io::Result<Option<ModelSelection>> {
        let workspace = self.workspace(chat_id)?;
        let target = self.model_path(workspace);
        self.restore_record(&target, workspace, MAX_MODEL_BYTES)
    }

    pub(super) fn restore_native_model(
        &self,
        project_id: &str,
        chat_id: &str,
    ) -> io::Result<Option<ModelSelection>> {
        let workspace = self.native_project(project_id)?;
        self.restore_record(&self.native_model_path(chat_id), workspace, MAX_MODEL_BYTES)
    }

    pub(super) fn save_native_model(
        &self,
        project_id: &str,
        chat_id: &str,
        selection: &ModelSelection,
    ) -> io::Result<()> {
        let workspace = self.native_project(project_id)?;
        self.save_record(
            &self.native_model_path(chat_id),
            workspace,
            selection,
            MAX_MODEL_BYTES,
        )
    }

    pub(super) fn restore_native_creations(
        &self,
        project_id: &str,
    ) -> io::Result<VecDeque<NativeCreation>> {
        let workspace = self.native_project(project_id)?;
        let rows = self
            .restore_record::<VecDeque<NativeCreation>>(
                &self.native_creation_path(workspace),
                workspace,
                MAX_NATIVE_CREATIONS_BYTES,
            )?
            .unwrap_or_default();
        validate_native_creations(&rows)?;
        Ok(rows)
    }

    pub(super) fn save_native_creations(
        &self,
        project_id: &str,
        creations: &VecDeque<NativeCreation>,
    ) -> io::Result<()> {
        validate_native_creations(creations)?;
        let workspace = self.native_project(project_id)?;
        self.save_record(
            &self.native_creation_path(workspace),
            workspace,
            creations,
            MAX_NATIVE_CREATIONS_BYTES,
        )
    }

    fn restore_record<T: serde::de::DeserializeOwned>(
        &self,
        target: &Path,
        workspace: &Workspace,
        limit: u64,
    ) -> io::Result<Option<T>> {
        match read_private(target, limit) {
            Ok(data) => {
                let record: ChatFile<T> = serde_json::from_slice(&data)
                    .map_err(|_| invalid("Stored workspace data is invalid"))?;
                if record.version != 1 || record.folder_id != workspace.folder_id {
                    return Err(invalid("Stored data belongs to a different workspace"));
                }
                Ok(Some(record.snapshot))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(super) fn save_model(&self, chat_id: &str, selection: &ModelSelection) -> io::Result<()> {
        let workspace = self.workspace(chat_id)?;
        let target = self.model_path(workspace);
        self.save_record(&target, workspace, selection, MAX_MODEL_BYTES)
    }

    fn save_record(
        &self,
        target: &Path,
        workspace: &Workspace,
        snapshot: &impl Serialize,
        byte_limit: u64,
    ) -> io::Result<()> {
        let record = ChatFile {
            version: 1,
            folder_id: workspace.folder_id.clone(),
            snapshot,
        };
        let body = serde_json::to_vec(&record)
            .map_err(|_| invalid("Could not serialize workspace state"))?;
        self.write_state(target, &body, byte_limit)
    }

    pub(super) fn chat_move(&self) -> io::Result<Option<super::chat_moves::Journal>> {
        match read_private(&self.chat_move_path(), 16 * 1024) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|_| invalid("The chat move journal is invalid")),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(super) fn save_chat_move(&self, journal: &super::chat_moves::Journal) -> io::Result<()> {
        let body = serde_json::to_vec(journal).map_err(io::Error::other)?;
        self.write_state(&self.chat_move_path(), &body, 16 * 1024)
    }

    pub(super) fn clear_chat_move(&self) -> io::Result<()> {
        fs::remove_file(self.chat_move_path())?;
        self.directory.sync_all()
    }

    fn chat_move_path(&self) -> PathBuf {
        self.state_dir.join("chat-move.json")
    }

    fn write_state(&self, target: &Path, body: &[u8], byte_limit: u64) -> io::Result<()> {
        if body.len() as u64 > byte_limit {
            return Err(invalid("Workspace state exceeds its storage limit"));
        }
        let temporary = self.state_dir.join(format!(".save-{}", Uuid::new_v4()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        let result = (|| {
            file.write_all(body)?;
            file.sync_all()?;
            fs::rename(&temporary, target)?;
            self.directory.sync_all()
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result
    }

    fn workspace(&self, chat_id: &str) -> io::Result<&Workspace> {
        self.entries
            .iter()
            .find(|entry| entry.chat.chat_id == chat_id)
            .ok_or_else(|| invalid("Unknown shared workspace chat"))
    }

    fn native_project(&self, project_id: &str) -> io::Result<&Workspace> {
        self.project(project_id)
            .filter(|entry| entry.history_folder().is_some())
            .ok_or_else(|| invalid("Unknown Mac workspace"))
    }

    fn native_model_path(&self, chat_id: &str) -> PathBuf {
        let id = Sha256::digest(chat_id.as_bytes());
        self.state_dir.join(format!("native-{id:x}.model.json"))
    }

    fn native_creation_path(&self, workspace: &Workspace) -> PathBuf {
        self.state_dir
            .join(format!("{}.native.json", workspace.chat.chat_id))
    }

    fn chat_path(&self, workspace: &Workspace) -> PathBuf {
        self.state_dir
            .join(format!("{}.json", workspace.chat.chat_id))
    }

    fn model_path(&self, workspace: &Workspace) -> PathBuf {
        self.state_dir
            .join(format!("{}.model.json", workspace.chat.chat_id))
    }
}

impl Workspace {
    pub(super) fn history_folder(&self) -> Option<&Path> {
        self.native_history.then_some(self.folder.as_path())
    }

    pub(super) fn history_namespace(&self) -> &Path {
        &self.history_namespace
    }

    fn new(config: WorkspaceConfig) -> io::Result<Self> {
        let id = config.id;
        let title = config.title.trim();
        if id.is_empty()
            || id.len() > 48
            || !id.as_bytes()[0].is_ascii_lowercase()
            || !id
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        {
            return Err(invalid(
                "Workspace IDs use lowercase letters, numbers, and hyphens",
            ));
        }
        if title.is_empty() || title.len() > 120 || title.chars().any(char::is_control) {
            return Err(invalid("Workspace names must use 1 to 120 visible bytes"));
        }
        if !config.folder.is_absolute() {
            return Err(invalid("Workspace folders must use absolute paths"));
        }
        let folder = if let Some(owner) = &config.linked_owner {
            if !config.native_history || !config.shared_files.is_empty()
                || !owner.pairing.is_absolute() || !kraken::claude_store::is_uuid(&owner.installation_id)
                || config.folder.file_name().is_none() || config.folder.to_str().is_none()
                || config.folder.components().collect::<PathBuf>().as_os_str() != config.folder.as_os_str()
                || config.folder.components().skip(1).any(|part| !matches!(part, Component::Normal(_)))
            {
                return Err(invalid("A linked workspace needs its paired installation, absolute workspace and native history"));
            }
            config.folder.clone()
        } else {
            let folder = config.folder.canonicalize()?;
            if !folder.is_dir() || folder.parent().is_none() || folder.to_str().is_none() {
                return Err(invalid("A workspace must be a specific UTF-8 folder"));
            }
            folder
        };
        if config.shared_files.len() > MAX_SHARED_FILES {
            return Err(invalid("Share up to four context files per workspace"));
        }
        let mut unique = HashSet::new();
        for relative in &config.shared_files {
            let filepath = Path::new(relative);
            if relative.is_empty()
                || relative.len() > 240
                || relative.chars().any(char::is_control)
                || relative.contains('\\')
                || filepath.components().any(|part| match part {
                    Component::Normal(name) => name.to_string_lossy().starts_with('.'),
                    _ => true,
                })
                || !unique.insert(relative)
            {
                return Err(invalid(
                    "Shared context files need unique, relative, visible paths",
                ));
            }
        }
        let folder_id = if let Some(owner) = &config.linked_owner {
            let mut hash = Sha256::new();
            hash.update(b"kraken-linked-workspace-v1\0");
            hash.update(owner.installation_id.as_bytes());
            hash.update(folder.as_os_str().as_encoded_bytes());
            format!("{:x}", hash.finalize())
        } else {
            format!("{:x}", Sha256::digest(folder.as_os_str().as_encoded_bytes()))
        };
        Ok(Self {
            project: Project {
                project_id: id.clone(),
                title: title.to_owned(),
            },
            chat: Chat {
                chat_id: format!("workspace-{id}"),
                project_id: id,
                title: if config.native_history {
                    "Preview chat".into()
                } else {
                    format!("{title} chat")
                },
                read_only: false,
                execution: None,
            },
            folder,
            history_namespace: config.folder,
            folder_id,
            native_history: config.native_history,
            shared_files: config.shared_files,
            linked_owner: config.linked_owner,
        })
    }
}

fn validate_native_creations(rows: &VecDeque<NativeCreation>) -> io::Result<()> {
    let mut seen = HashSet::new();
    if rows.len() > MAX_NATIVE_CREATIONS
        || rows.iter().any(|row| {
            !kraken::claude_store::is_uuid(&row.request_id)
                || !seen.insert(&row.request_id)
                || !valid_record_id(&row.engine)
                || row
                    .thread
                    .as_deref()
                    .is_some_and(|thread| !valid_record_id(thread))
        })
    {
        return Err(invalid("Invalid Mac chat creation state"));
    }
    Ok(())
}

fn validate_chat(chat: &StoredChat) -> io::Result<()> {
    let mut total = 0;
    if chat.items.len() > MAX_STORED_ITEMS {
        return Err(invalid("Workspace chat exceeds its item limit"));
    }
    for item in &chat.items {
        total += item.text.len();
        if !matches!(item.kind, ItemKind::User | ItemKind::Assistant)
            || !valid_record_id(&item.item_id)
            || !valid_record_id(&item.turn_id)
            || total > MAX_STORED_TEXT_BYTES
        {
            return Err(invalid("Invalid workspace chat item"));
        }
    }
    if let Some(turn) = &chat.turn {
        if !valid_record_id(&turn.turn_id)
            || turn
                .message
                .as_ref()
                .is_some_and(|message| message.len() > 512)
        {
            return Err(invalid("Invalid workspace chat turn"));
        }
    }
    Ok(())
}

fn valid_record_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)
}

pub(super) fn read_private(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    check_owner_file(&file)?;
    let mut data = Vec::new();
    file.take(limit + 1).read_to_end(&mut data)?;
    if data.len() as u64 > limit {
        return Err(invalid(
            "Workspace configuration or state exceeds its size limit",
        ));
    }
    Ok(data)
}

pub(super) fn check_owner_file(file: &File) -> io::Result<()> {
    let metadata = file.metadata()?;
    if !metadata.is_file()
        || metadata.uid() != owner()
        || metadata.mode() & 0o777 != 0o600
        || metadata.nlink() != 1
    {
        return Err(invalid(
            "Workspace files must be private regular files (0600)",
        ));
    }
    Ok(())
}

fn owner() -> u32 {
    unsafe { libc::geteuid() }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kraken::client_protocol::TurnStatus;
    use serde_json::json;
    use std::os::unix::fs::{PermissionsExt, symlink};

    struct Scratch(PathBuf);
    impl Scratch {
        fn new() -> io::Result<Self> {
            let path =
                std::env::temp_dir().join(format!("kraken-workspaces-test-{}", Uuid::new_v4()));
            fs::DirBuilder::new().mode(0o700).create(&path)?;
            Ok(Self(path.canonicalize()?))
        }

        fn write_catalog(&self, value: serde_json::Value) -> io::Result<PathBuf> {
            let target = self.0.join("catalog.json");
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(0o600)
                .open(&target)?;
            file.write_all(value.to_string().as_bytes())?;
            Ok(target)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn restores_native_reservations_and_model_until_the_archive_exists() -> io::Result<()> {
        let scratch = Scratch::new()?;
        let one = scratch.0.join("one");
        let two = scratch.0.join("two");
        fs::create_dir(&one)?;
        fs::create_dir(&two)?;
        let catalog = scratch.write_catalog(json!({"projects": [
            {"id": "one", "title": "One", "folder": one, "native_history": true},
            {"id": "two", "title": "Two", "folder": two, "native_history": true},
        ]}))?;
        let state = scratch.0.join("state");
        let receipt = Uuid::new_v4().to_string();
        let thread = Uuid::new_v4().to_string();
        let chat_id = format!("native:one:codex:{:064x}", 1);
        let model = ModelSelection {
            model_id: "openai/fixture-model".into(),
            effort: Some("high".into()),
        };
        {
            let store = WorkspaceStore::open(&catalog, &state)?;
            let mut rows = VecDeque::from([NativeCreation {
                request_id: receipt.clone(),
                engine: "desktop-fixture".into(),
                vendor: ChatVendor::OpenAi,
                thread: None,
            }]);
            store.save_native_creations("one", &rows)?;
            assert!(store.restore_native_creations("one")?[0].thread.is_none());
            rows[0].thread = Some(thread.clone());
            store.save_native_creations("one", &rows)?;
            store.save_native_model("one", &chat_id, &model)?;
        }
        let store = WorkspaceStore::open(&catalog, &state)?;
        let rows = store.restore_native_creations("one")?;
        assert_eq!(rows[0].request_id, receipt);
        assert_eq!(rows[0].thread.as_deref(), Some(thread.as_str()));
        assert_eq!(
            fs::metadata(state.join("workspace-one.native.json"))?.mode() & 0o777,
            0o600
        );
        assert!(store.restore_native_creations("two")?.is_empty());
        assert_eq!(store.restore_native_model("one", &chat_id)?, Some(model));
        assert!(store.restore_native_model("two", &chat_id).is_err());
        Ok(())
    }

    #[test]
    fn restores_private_chat_records_only_for_the_configured_workspace() -> io::Result<()> {
        let scratch = Scratch::new()?;
        let one = scratch.0.join("one");
        let two = scratch.0.join("two");
        fs::create_dir(&one)?;
        fs::create_dir(&two)?;
        let catalog = scratch.write_catalog(json!({"projects": [
            {"id": "one", "title": "One", "folder": one},
            {"id": "two", "title": "Two", "folder": two},
        ]}))?;
        let state = scratch.0.join("state");
        let chat = StoredChat {
            items: VecDeque::from([Item {
                item_id: "item".into(),
                turn_id: "turn".into(),
                kind: ItemKind::User,
                tool_call_id: None,
                text: "private prompt".into(),
            }]),
            turn: Some(Turn {
                turn_id: "turn".into(),
                status: TurnStatus::Running,
                message: None,
            }),
            truncated: false,
        };
        {
            let store = WorkspaceStore::open(&catalog, &state)?;
            assert_eq!(store.entries()[0].project.project_id, "one");
            assert!(WorkspaceStore::open(&catalog, &state).is_err());
            store.save_chat("workspace-one", &chat)?;
            assert!(store.restore_model("workspace-one")?.is_none());
            store.save_model(
                "workspace-one",
                &ModelSelection {
                    model_id: "anthropic/sonnet".into(),
                    effort: Some("high".into()),
                },
            )?;
            assert!(store.save_chat("workspace-other", &chat).is_err());
            assert!(store.restore_chat("workspace-two")?.items.is_empty());
            assert!(store.restore_model("workspace-two")?.is_none());
        }
        let store = WorkspaceStore::open(&catalog, &state)?;
        let restored = store.restore_chat("workspace-one")?;
        assert_eq!(restored.items, chat.items);
        assert_eq!(restored.turn, chat.turn);
        assert_eq!(
            store
                .restore_model("workspace-one")?
                .unwrap()
                .effort
                .as_deref(),
            Some("high")
        );
        assert!(store.restore_chat("../workspace-one").is_err());
        let state_file = state.join("workspace-one.json");
        assert_eq!(fs::metadata(&state_file)?.mode() & 0o777, 0o600);
        fs::set_permissions(&state_file, fs::Permissions::from_mode(0o644))?;
        assert!(store.restore_chat("workspace-one").is_err());
        fs::set_permissions(&state_file, fs::Permissions::from_mode(0o600))?;
        drop(store);
        let catalog = scratch.write_catalog(json!({"projects": [
            {"id": "one", "title": "Renamed", "folder": two},
        ]}))?;
        let remapped = WorkspaceStore::open(&catalog, &state)?;
        assert!(remapped.restore_chat("workspace-one").is_err());
        Ok(())
    }

    #[test]
    fn bounds_shared_text_and_rejects_symlinks_and_unlisted_files() -> io::Result<()> {
        let scratch = Scratch::new()?;
        let folder = scratch.0.join("shared");
        let state = scratch.0.join("state");
        let outside = scratch.0.join("outside.txt");
        fs::create_dir(&folder)?;
        fs::write(&outside, "another workspace")?;
        let readme = folder.join("README.md");
        fs::write(&readme, "approved context")?;
        fs::write(folder.join("other.txt"), "unlisted")?;
        let catalog = scratch.write_catalog(json!({"projects": [{
            "id": "demo", "title": "Demo", "folder": folder, "shared_files": ["README.md"]
        }]}))?;
        let store = WorkspaceStore::open(&catalog, &state)?;
        let context = store.context_for_chat("workspace-demo")?;
        assert_eq!(context.len(), 1);
        assert_eq!(context[0].text, "approved context");
        assert_eq!(context[0].path, "README.md");
        assert!(serde_json::to_string(&context)?.find("unlisted").is_none());
        fs::write(&readme, vec![b'a'; MAX_SHARED_TEXT_BYTES + 1])?;
        assert!(store.context_for_chat("workspace-demo").is_err());
        fs::remove_file(&readme)?;
        symlink(outside, &readme)?;
        assert!(store.context_for_chat("workspace-demo").is_err());
        Ok(())
    }
}
