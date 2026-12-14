//! Bounded, read-only projections of the Mac owner's saved provider chats.
use super::desktop_client::Target;
use kraken::claude_store;
use kraken::client_protocol::{Chat, ChatExecution, ChatVendor, Item, ItemKind};
use kraken::codex_handoff_store::Fences;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::ffi::{CStr, CString, OsStr};
use std::fs::{File, Metadata};
use std::io::{self, Read, Seek, SeekFrom};
use std::ops::ControlFlow;
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const ENTRY_SCAN_LIMIT: usize = 2048;
const SOURCE_SCAN_LIMIT: usize = 512;
const CODEX_DIRECTORY_LIMIT: usize = 730;
const CATALOG_LIMIT: usize = 96;
const CATALOG_CACHE_LIMIT: usize = 16;
const CATALOG_CACHE_TTL: Duration = Duration::from_secs(60);
const HEAD_BYTES: u64 = 96 * 1024;
const TAIL_BYTES: u64 = 1024 * 1024;
const HISTORY_SCAN_BYTES: u64 = 4 * TAIL_BYTES;
const TURN_SCOPE_SCAN_BYTES: u64 = 64 * TAIL_BYTES;
const ITEM_BYTES: usize = 4096;
const SNAPSHOT_WIRE_BUDGET: usize = 48 * 1024;
const TITLE_BYTES: usize = 120;
const TITLE_HEAD_BYTES: u64 = 1024 * 1024;
const TITLE_INDEX_BYTES: u64 = 4 * 1024 * 1024;
const CLAUDE_TITLE_SCAN_BYTES: u64 = 8 * TAIL_BYTES;
const MAX_CWD_ALIASES: usize = 64;

pub(super) struct NativeHistory {
    codex_home: Option<Arc<File>>,
    codex_fences: Fences,
    claude_home: Option<Arc<File>>,
    claude_fences: Fences,
    catalogs: Mutex<HashMap<CatalogScope, Arc<Mutex<CachedCatalog>>>>,
}

#[derive(PartialEq, Eq, Hash)]
struct CatalogScope {
    workspace: PathBuf,
    namespace: PathBuf,
    project_id: String,
}

#[derive(Default)]
struct CachedCatalog {
    rows: Vec<CatalogChat>,
    loaded_at: Option<Instant>,
    codex_index_revision: Option<FileRevision>,
    import_revisions: [Option<FileRevision>; 2],
}

type FileRevision = (u64, u64, u64, SystemTime);

fn file_revision(file: &File) -> Option<FileRevision> {
    let metadata = file.metadata().ok()?;
    Some((metadata.dev(), metadata.ino(), metadata.len(), metadata.modified().ok()?))
}

struct CatalogChat {
    chat: Chat,
    identity: Option<(Provider, uuid::Uuid)>,
}

pub(super) struct NativeTranscript {
    pub(super) chat: Chat,
    pub(super) items: Vec<Item>,
    pub(super) truncated: bool,
    pub(super) target: Target,
    pub(super) source: NativeSource,
}

pub(super) struct NativeSource {
    file: File,
    profile: Option<Arc<File>>,
    provider: Provider,
    session: String,
    chat_id: String,
    workspace: PathBuf,
    revision: (u64, SystemTime),
}

impl NativeSource {
    pub(super) fn refresh(&mut self) -> io::Result<Option<(Vec<Item>, bool)>> {
        check_archive_file(&self.file, self.profile.as_deref(), &self.provider.thread(&self.session))?;
        let metadata = self.file.metadata()?;
        let revision = (metadata.len(), metadata.modified()?);
        if revision == self.revision {
            return Ok(None);
        }
        verify_archive(
            &mut self.file,
            self.provider,
            &self.session,
            &self.workspace,
        )
        .ok_or_else(|| invalid("Native chat scope or identity changed"))?;
        let tail = Segment::read(&mut self.file, true, TAIL_BYTES)?;
        let parser = MessageParser::for_segment(
            &mut self.file,
            tail.offset,
            self.provider,
            &self.session,
            &self.workspace,
        )?;
        let body = project_tail(tail, &self.chat_id, parser);
        self.revision = revision;
        Ok(Some(body))
    }

    pub(super) fn history_page(
        &mut self,
        before: Option<&str>,
    ) -> io::Result<(Vec<Item>, Option<String>)> {
        check_archive_file(&self.file, self.profile.as_deref(), &self.provider.thread(&self.session))?;
        let metadata = self.file.metadata()?;
        verify_archive(
            &mut self.file,
            self.provider,
            &self.session,
            &self.workspace,
        )
        .ok_or_else(|| invalid("Native chat scope or identity changed"))?;
        let fingerprint = digest(&[
            b"history-file-v1",
            self.chat_id.as_bytes(),
            &metadata.dev().to_le_bytes(),
            &metadata.ino().to_le_bytes(),
        ]);
        let cursor = match before {
            None => HistoryCursor {
                end: metadata.len(),
                part: None,
            },
            Some(value) => HistoryCursor::decode(value, &fingerprint)
                .filter(|cursor| cursor.end <= metadata.len())
                .ok_or_else(|| invalid("Chat history cursor is unavailable"))?,
        };
        let scan_start = cursor.end.saturating_sub(HISTORY_SCAN_BYTES);
        let segment = Segment::from_range(&mut self.file, scan_start, cursor.end, metadata.len())?;
        let mut parser = MessageParser::for_segment(
            &mut self.file,
            segment.offset,
            self.provider,
            &self.session,
            &self.workspace,
        )?;
        let mut selected = VecDeque::<HistoryPart>::new();
        let mut used = 0;
        let mut evicted = false;
        for (offset, end, record) in segment.lines() {
            let cutoff = if end == cursor.end { cursor.part } else { None };
            let mut record_part = 0u32;
            for (index, message) in parser.read(offset, record.as_ref()).into_iter().enumerate() {
                let mut remaining = message.text.as_str();
                let mut part = 0;
                while !remaining.is_empty() && cutoff.is_none_or(|cutoff| record_part < cutoff) {
                    let boundary = remaining.floor_char_boundary(remaining.len().min(ITEM_BYTES));
                    let (chunk, rest) = remaining.split_at(boundary);
                    let cost = chunk.len() * 6 + 512;
                    while used + cost > SNAPSHOT_WIRE_BUDGET {
                        let Some(oldest) = selected.pop_front() else { break };
                        used -= oldest.cost;
                        evicted = true;
                    }
                    selected.push_back(HistoryPart {
                        item: message.item(&self.chat_id, offset, index, part, chunk.into()),
                        before: if record_part == 0 {
                            HistoryCursor { end: offset, part: None }
                        } else {
                            HistoryCursor { end, part: Some(record_part) }
                        },
                        cost,
                    });
                    used += cost;
                    remaining = rest;
                    part += 1;
                    record_part += 1;
                }
            }
        }
        let next = if evicted {
            selected.front().map(|row| row.before)
        } else if scan_start > 0 {
            let boundary = if segment.offset < cursor.end {
                segment.offset
            } else {
                scan_start
            };
            Some(HistoryCursor {
                end: boundary,
                part: None,
            })
        } else {
            None
        };
        Ok((
            selected.into_iter().map(|row| row.item).collect(),
            next.map(|cursor| cursor.encode(&fingerprint)),
        ))
    }
}

struct HistoryPart {
    item: Item,
    before: HistoryCursor,
    cost: usize,
}

#[derive(Clone, Copy)]
struct HistoryCursor {
    end: u64,
    part: Option<u32>,
}

impl HistoryCursor {
    fn encode(self, fingerprint: &str) -> String {
        let fields = format!("{:016x}.{:08x}", self.end, self.part.unwrap_or(0));
        let check = digest(&[
            b"history-cursor-v1",
            fingerprint.as_bytes(),
            fields.as_bytes(),
        ]);
        format!("{fields}.{check}")
    }

    fn decode(value: &str, fingerprint: &str) -> Option<Self> {
        if value.len() != 90 {
            return None;
        }
        let (end, rest) = value.split_once('.')?;
        let (part, _) = rest.split_once('.')?;
        let end = u64::from_str_radix(end, 16).ok()?;
        let part = u32::from_str_radix(part, 16).ok()?;
        let cursor = Self {
            end,
            part: (part != 0).then_some(part),
        };
        (cursor.encode(fingerprint) == value).then_some(cursor)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Provider {
    Codex,
    Claude,
}

impl Provider {
    fn thread(self, session: &str) -> String {
        match self {
            Self::Codex => session.to_owned(),
            Self::Claude => claude_store::thread_id(session),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
        }
    }

    fn title(self) -> &'static str {
        match self {
            Self::Codex => "Codex",
            Self::Claude => "Claude",
        }
    }

    fn target(self, workspace: &Path, session: &str) -> Target {
        Target {
            workspace: workspace.to_owned(),
            thread: match self {
                Self::Codex => session.to_owned(),
                Self::Claude => claude_store::thread_id(session),
            },
            model_prefix: match self {
                Self::Codex => "openai/",
                Self::Claude => "anthropic/",
            },
        }
    }

    fn chat_id(self, workspace: &Path, project: &str, session: &str) -> String {
        let key = digest(&[
            b"kraken-native-chat-v1",
            workspace.as_os_str().as_bytes(),
            project.as_bytes(),
            self.name().as_bytes(),
            session.as_bytes(),
        ]);
        format!("native:{project}:{}:{key}", self.name())
    }
}

/// Use the same opaque ID for the desktop reservation and its eventual archive.
pub(super) fn created_chat(
    project_id: &str,
    workspace: &Path,
    vendor: ChatVendor,
    thread: &str,
) -> Option<(Chat, Target)> {
    let (provider, session) = match vendor {
        ChatVendor::OpenAi if claude_store::is_uuid(thread) => (Provider::Codex, thread),
        ChatVendor::OpenAi => return None,
        ChatVendor::Anthropic => (Provider::Claude, claude_store::session_id(thread)?),
    };
    Some((
        Chat {
            chat_id: provider.chat_id(workspace, project_id, session),
            project_id: project_id.to_owned(),
            title: format!("New {} chat", provider.title()),
            read_only: false,
            execution: execution_key_for_thread(thread).map(|key| ChatExecution {
                key, state: kraken::engine::CodexCatalogHandoff::Local,
            }),
        },
        provider.target(workspace, session),
    ))
}

impl NativeHistory {
    pub(super) fn new(home: &Path) -> io::Result<Self> {
        if !home.is_absolute() || home.parent().is_none() {
            return Err(invalid("Native history needs the owner's home directory"));
        }
        let mut directory = File::open("/")?;
        for component in home.components().skip(1) {
            let Component::Normal(name) = component else {
                return Err(invalid("Invalid native history home"));
            };
            directory = open_entry(&directory, name, libc::O_DIRECTORY)?;
        }
        check_owner(&directory, true)?;
        let codex_home = optional_directory(&directory, ".codex")?;
        let claude = optional_directory(&directory, ".claude")?;
        Ok(Self {
            codex_home: codex_home.map(Arc::new),
            codex_fences: Fences::for_profile(&home.join(".codex")),
            claude_home: claude.map(Arc::new),
            claude_fences: Fences::for_profile(&home.join(".claude")),
            catalogs: Mutex::new(HashMap::new()),
        })
    }

    pub(super) fn invalidate_catalog(&self, project_id: &str) {
        if let Ok(mut catalogs) = self.catalogs.lock() {
            catalogs.retain(|scope, _| scope.project_id != project_id);
        }
    }

    pub(super) fn list(
        &self,
        workspace: &Path,
        project_id: &str,
        native_namespace: &Path,
    ) -> io::Result<Vec<Chat>> {
        validate_scope(workspace, project_id, native_namespace)?;
        let codex_index = self.codex_title_index();
        let codex_index_revision = codex_index.as_ref().and_then(file_revision);
        let import_revisions = [&self.codex_home, &self.claude_home].map(|profile| profile.as_ref()
            .and_then(|home| optional_directory(home, ".kraken-chat-imports").ok().flatten())
            .as_ref().and_then(file_revision));
        let scope = CatalogScope {
            workspace: workspace.to_owned(),
            namespace: native_namespace.to_owned(),
            project_id: project_id.to_owned(),
        };
        let catalog = {
            let mut catalogs = self
                .catalogs
                .lock()
                .map_err(|_| io::Error::other("Native history catalog is unavailable"))?;
            if let Some(cached) = catalogs.get(&scope) {
                Arc::clone(cached)
            } else if catalogs.len() < CATALOG_CACHE_LIMIT {
                Arc::clone(catalogs.entry(scope).or_default())
            } else {
                // Configured workspaces fit in the cache. Extra keys cannot grow it.
                drop(catalogs);
                let rows = self.scan_catalog(workspace, project_id, native_namespace, codex_index)?;
                return Ok(self.catalog_chats(&rows));
            }
        };
        // Only simultaneous refreshes for this exact scope share a lock.
        let mut catalog = catalog
            .lock()
            .map_err(|_| io::Error::other("Native history catalog is unavailable"))?;
        if catalog.codex_index_revision != codex_index_revision
            || catalog.import_revisions != import_revisions
            || catalog
                .loaded_at
                .is_none_or(|loaded_at| loaded_at.elapsed() >= CATALOG_CACHE_TTL)
        {
            *catalog = CachedCatalog {
                rows: self.scan_catalog(workspace, project_id, native_namespace, codex_index)?,
                loaded_at: Some(Instant::now()),
                codex_index_revision,
                import_revisions,
            };
        }
        Ok(self.catalog_chats(&catalog.rows))
    }

    fn catalog_chats(&self, rows: &[CatalogChat]) -> Vec<Chat> {
        rows.iter().map(|row| {
            let mut chat = row.chat.clone();
            // A release can change while the archive titles are still cached.
            chat.execution = row.identity.and_then(|(provider, session)| self.execution(provider, session));
            chat
        }).collect()
    }

    fn execution(&self, provider: Provider, session: uuid::Uuid) -> Option<ChatExecution> {
        let fence = match provider {
            Provider::Codex => &self.codex_fences,
            Provider::Claude => &self.claude_fences,
        };
        let thread = provider.thread(&session.to_string());
        let state = fence.catalog_handoff(&thread).unwrap_or(kraken::engine::CodexCatalogHandoff::PendingPublication);
        Some(ChatExecution { key: execution_key_for_thread(&thread)?, state })
    }

    fn scan_catalog(
        &self,
        workspace: &Path,
        project_id: &str,
        native_namespace: &Path,
        codex_index: Option<File>,
    ) -> io::Result<Vec<CatalogChat>> {
        let codex_titles = Self::codex_titles(codex_index);
        let mut chats = Vec::new();
        self.visit(
            workspace,
            native_namespace,
            None,
            &mut |provider, session, mut file| {
                if verify_archive(&mut file, provider, session, workspace).is_none() {
                    return ControlFlow::Continue(());
                }
                let updated = file
                    .metadata()
                    .and_then(|data| data.modified())
                    .unwrap_or(UNIX_EPOCH);
                let heading = archive_title(&mut file, provider, session, workspace, &codex_titles);
                let unnamed = heading.is_none();
                let chat = CatalogChat {
                    chat: make_chat(provider, session, workspace, project_id, heading),
                    identity: uuid::Uuid::parse_str(session).ok().map(|session| (provider, session)),
                };
                chats.push((updated, chat, unnamed));
                ControlFlow::Continue(())
            },
        )?;
        chats.sort_by(|(a_date, a, _), (b_date, b, _)| {
            b_date.cmp(a_date).then_with(|| a.chat.chat_id.cmp(&b.chat.chat_id))
        });
        let mut seen = HashSet::new();
        let mut chats: Vec<_> = chats
            .into_iter()
            .filter(|(_, row, _)| seen.insert(row.chat.chat_id.clone()))
            .take(CATALOG_LIMIT)
            .collect();
        disambiguate_titles(&mut chats);
        Ok(chats.into_iter().map(|(_, chat, _)| chat).collect())
    }

    fn codex_title_index(&self) -> Option<File> {
        let home = self.codex_home.as_ref()?;
        owner_file(home, OsStr::new("session_index.jsonl")).ok()
    }

    fn codex_titles(index: Option<File>) -> HashMap<String, String> {
        let Some(mut index) = index else {
            return HashMap::new();
        };
        let Ok(entries) = Segment::read(&mut index, true, TITLE_INDEX_BYTES) else {
            return HashMap::new();
        };
        let mut titles = HashMap::new();
        for (_, record) in entries.records() {
            let Some(record) = record else {
                continue;
            };
            let Some(id) = record["id"].as_str().filter(|id| claude_store::is_uuid(id)) else {
                continue;
            };
            let Some(title) = record["thread_name"].as_str() else {
                continue;
            };
            if let Some(title) = title_line(title) {
                titles.insert(id.to_owned(), title);
            } else {
                titles.remove(id);
            }
        }
        titles
    }

    pub(super) fn open(
        &self,
        workspace: &Path,
        project_id: &str,
        chat_id: &str,
        native_namespace: &Path,
    ) -> io::Result<Option<NativeTranscript>> {
        validate_scope(workspace, project_id, native_namespace)?;
        let prefix = format!("native:{project_id}:");
        let Some((name, key)) = chat_id
            .strip_prefix(&prefix)
            .and_then(|id| id.split_once(':'))
        else {
            return Ok(None);
        };
        if !matches!(name, "codex" | "claude")
            || key.len() != 64
            || !key.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Ok(None);
        }
        let mut best: Option<(SystemTime, NativeTranscript)> = None;
        let wanted_provider = if name == "codex" {
            Provider::Codex
        } else {
            Provider::Claude
        };
        let codex_titles = if wanted_provider == Provider::Codex {
            Self::codex_titles(self.codex_title_index())
        } else {
            HashMap::new()
        };
        self.visit(
            workspace,
            native_namespace,
            Some(wanted_provider),
            &mut |provider, session, mut file| {
                if provider.name() != name
                    || provider.chat_id(workspace, project_id, session) != chat_id
                {
                    return ControlFlow::Continue(());
                }
                if verify_archive(&mut file, provider, session, workspace).is_none() {
                    return ControlFlow::Continue(());
                }
                let Ok(metadata) = file.metadata() else {
                    return ControlFlow::Continue(());
                };
                let updated = metadata.modified().unwrap_or(UNIX_EPOCH);
                if best
                    .as_ref()
                    .is_some_and(|(current, _)| *current >= updated)
                {
                    return ControlFlow::Continue(());
                }
                let Some(tail) = Segment::read(&mut file, true, TAIL_BYTES).ok() else {
                    return ControlFlow::Continue(());
                };
                let heading = archive_title(&mut file, provider, session, workspace, &codex_titles);
                let mut chat = make_chat(provider, session, workspace, project_id, heading);
                chat.execution = uuid::Uuid::parse_str(session).ok().and_then(|session| self.execution(provider, session));
                let Ok(parser) = MessageParser::for_segment(
                    &mut file,
                    tail.offset,
                    provider,
                    session,
                    workspace,
                ) else {
                    return ControlFlow::Continue(());
                };
                let (items, truncated) = project_tail(tail, &chat.chat_id, parser);
                let source = NativeSource {
                    file,
                    profile: match provider {
                        Provider::Codex => self.codex_home.clone(),
                        Provider::Claude => self.claude_home.clone(),
                    },
                    provider,
                    session: session.to_owned(),
                    chat_id: chat.chat_id.clone(),
                    workspace: workspace.to_owned(),
                    revision: (metadata.len(), updated),
                };
                let transcript = NativeTranscript {
                    chat,
                    items,
                    truncated,
                    source,
                    target: provider.target(workspace, session),
                };
                best = Some((updated, transcript));
                ControlFlow::Continue(())
            },
        )?;
        Ok(best.map(|(_, transcript)| transcript))
    }

    fn visit(
        &self,
        workspace: &Path,
        native_namespace: &Path,
        only: Option<Provider>,
        visit: &mut impl FnMut(Provider, &str, File) -> ControlFlow<()>,
    ) -> io::Result<()> {
        if only.is_none_or(|provider| provider == Provider::Claude)
            && let Some(home) = self.claude_home.as_deref()
            && let Some(claude) = optional_directory(home, "projects")?
        {
            let canonical_slug = claude_store::project_dir(Path::new(""), workspace);
            let native_slug = claude_store::project_dir(Path::new(""), native_namespace);
            let mut slugs = vec![&canonical_slug];
            if native_slug != canonical_slug {
                slugs.push(&native_slug);
            }
            for slug in slugs {
                let Some(name) = slug.file_name() else {
                    continue;
                };
                let Ok(directory) = owner_directory(&claude, name) else {
                    continue;
                };
                for (_, name) in recent_claude_names(&directory, home)?
                    .into_iter()
                    .take(SOURCE_SCAN_LIMIT)
                {
                    let Some(session) = claude_session(&name) else {
                        continue;
                    };
                    if let Ok(file) = open_entry(&directory, OsStr::new(&name), libc::O_NONBLOCK)
                        && check_archive_file(&file, Some(home), &claude_store::thread_id(session)).is_ok()
                        && visit(Provider::Claude, session, file).is_break()
                    {
                        return Ok(());
                    }
                }
            }
        }
        if only.is_none_or(|provider| provider == Provider::Codex)
            && let Some(home) = self.codex_home.as_deref()
            && let Some(codex) = optional_directory(home, "sessions")?
        {
            let mut budget = ScanBudget {
                files: SOURCE_SCAN_LIMIT,
                directories: CODEX_DIRECTORY_LIMIT,
            };
            let _ = walk_codex(&codex, home, 0, &mut budget, visit)?;
        }
        Ok(())
    }
}

pub(super) fn execution_key(session: uuid::Uuid) -> String {
    digest(&[b"kraken-codex-execution-v1", session.as_bytes()])
}

pub(super) fn execution_key_for_thread(thread: &str) -> Option<String> {
    if let Some(session) = claude_store::session_id(thread) {
        let session = uuid::Uuid::parse_str(session).ok()?;
        Some(digest(&[b"kraken-claude-execution-v1", session.as_bytes()]))
    } else {
        uuid::Uuid::parse_str(thread).ok().map(execution_key)
    }
}

fn validate_scope(workspace: &Path, project_id: &str, native_namespace: &Path) -> io::Result<()> {
    if project_id.is_empty()
        || project_id.len() > 48
        || !project_id.as_bytes()[0].is_ascii_lowercase()
        || !project_id
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        || workspace.parent().is_none()
        || workspace.to_str().is_none()
        || !workspace.is_dir()
        || workspace.canonicalize()? != workspace
        || !clean_absolute(native_namespace)
        || native_namespace.canonicalize()? != workspace
    {
        return Err(invalid(
            "Native history requires an exact configured workspace",
        ));
    }
    Ok(())
}

fn clean_absolute(path: &Path) -> bool {
    path.is_absolute()
        && path
            .components()
            .skip(1)
            .all(|part| matches!(part, Component::Normal(_)))
}

fn make_chat(
    provider: Provider,
    session: &str,
    workspace: &Path,
    project_id: &str,
    heading: Option<String>,
) -> Chat {
    let label = provider.title();
    let title = heading
        .map(|heading| format!("{label} · {heading}"))
        .unwrap_or_else(|| format!("{label} chat"));
    Chat {
        chat_id: provider.chat_id(workspace, project_id, session),
        project_id: project_id.into(),
        title,
        read_only: true,
        execution: None,
    }
}

struct ScanBudget {
    files: usize,
    directories: usize,
}

fn walk_codex(
    directory: &File,
    home: &File,
    depth: usize,
    budget: &mut ScanBudget,
    visit: &mut impl FnMut(Provider, &str, File) -> ControlFlow<()>,
) -> io::Result<ControlFlow<()>> {
    if budget.directories == 0 {
        return Ok(ControlFlow::Break(()));
    }
    budget.directories -= 1;
    for name in directory_names(directory)?.into_iter().rev() {
        if budget.files == 0 {
            return Ok(ControlFlow::Break(()));
        }
        if depth == 3 {
            let Some(session) = codex_session(&name) else {
                continue;
            };
            budget.files -= 1;
            if let Ok(file) = open_entry(directory, OsStr::new(&name), libc::O_NONBLOCK)
                && check_archive_file(&file, Some(home), session).is_ok()
                && visit(Provider::Codex, session, file).is_break()
            {
                return Ok(ControlFlow::Break(()));
            }
        } else if name.len() == if depth == 0 { 4 } else { 2 }
            && name.bytes().all(|byte| byte.is_ascii_digit())
            && let Ok(child) = owner_directory(directory, OsStr::new(&name))
            && walk_codex(&child, home, depth + 1, budget, visit)?.is_break()
        {
            return Ok(ControlFlow::Break(()));
        }
    }
    Ok(ControlFlow::Continue(()))
}

fn codex_session(name: &str) -> Option<&str> {
    let stem = name.strip_prefix("rollout-")?.strip_suffix(".jsonl")?;
    let (date, id) = stem.split_at_checked(stem.len().checked_sub(36)?)?;
    (date.ends_with('-') && claude_store::is_uuid(id)).then_some(id)
}

fn claude_session(name: &str) -> Option<&str> {
    let id = name.strip_suffix(".jsonl")?;
    claude_store::is_uuid(id).then_some(id)
}

fn recent_claude_names(directory: &File, home: &File) -> io::Result<Vec<(SystemTime, String)>> {
    let mut files = directory_names(directory)?
        .into_iter()
        .filter_map(|name| {
            let session = claude_session(&name)?;
            let file = open_entry(directory, OsStr::new(&name), libc::O_NONBLOCK).ok()?;
            check_archive_file(&file, Some(home), &claude_store::thread_id(session)).ok()?;
            let date = file.metadata().ok()?.modified().ok()?;
            Some((date, name))
        })
        .collect::<Vec<_>>();
    files.sort_unstable_by(|(a_date, a_name), (b_date, b_name)| {
        b_date.cmp(a_date).then_with(|| a_name.cmp(b_name))
    });
    Ok(files)
}

fn optional_directory(parent: &File, name: &str) -> io::Result<Option<File>> {
    match owner_directory(parent, OsStr::new(name)) {
        Ok(directory) => Ok(Some(directory)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn owner_directory(parent: &File, name: &OsStr) -> io::Result<File> {
    let directory = open_entry(parent, name, libc::O_DIRECTORY)?;
    check_owner(&directory, true)?;
    Ok(directory)
}

fn owner_file(parent: &File, name: &OsStr) -> io::Result<File> {
    let file = open_entry(parent, name, libc::O_NONBLOCK)?;
    check_owner(&file, false)?;
    Ok(file)
}

fn open_entry(parent: &File, name: &OsStr, flags: i32) -> io::Result<File> {
    let name = CString::new(name.as_bytes())?;
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | flags,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}

fn check_owner(file: &File, directory: bool) -> io::Result<()> {
    let metadata = owner_metadata(file, directory)?;
    if !directory && metadata.nlink() != 1 {
        return Err(invalid("Untrusted native history entry"));
    }
    Ok(())
}

fn owner_metadata(file: &File, directory: bool) -> io::Result<Metadata> {
    let metadata = file.metadata()?;
    if metadata.uid() != unsafe { libc::geteuid() }
        || metadata.mode() & 0o022 != 0
        || if directory { !metadata.is_dir() } else { !metadata.is_file() }
    {
        return Err(invalid("Untrusted native history entry"));
    }
    Ok(metadata)
}

fn check_archive_file(file: &File, profile: Option<&File>, thread: &str) -> io::Result<()> {
    let metadata = owner_metadata(file, false)?;
    if metadata.nlink() == 1 {
        return Ok(());
    }
    // A signed import publishes its private rollout under the provider's session tree.
    if metadata.nlink() == 2 && let Some(home) = profile {
        let imports = owner_directory(home, OsStr::new(".kraken-chat-imports"))?;
        let entry = owner_directory(&imports, OsStr::new(thread))?;
        owner_file(&entry, OsStr::new("published"))?;
        let rollout = open_entry(&entry, OsStr::new("rollout.jsonl"), libc::O_NONBLOCK)?;
        let imported = owner_metadata(&rollout, false)?;
        if metadata.dev() == imported.dev() && metadata.ino() == imported.ino() {
            return Ok(());
        }
    }
    Err(invalid("Untrusted native history entry"))
}

struct DirectoryStream(*mut libc::DIR);

impl Drop for DirectoryStream {
    fn drop(&mut self) {
        unsafe { libc::closedir(self.0) };
    }
}

fn directory_names(directory: &File) -> io::Result<Vec<String>> {
    // A new descriptor gives each scan its own directory position.
    let fd = open_entry(directory, OsStr::new("."), libc::O_DIRECTORY)?.into_raw_fd();
    let stream = unsafe { libc::fdopendir(fd) };
    if stream.is_null() {
        let error = io::Error::last_os_error();
        unsafe { libc::close(fd) };
        return Err(error);
    }
    let stream = DirectoryStream(stream);
    let mut names = Vec::new();
    for _ in 0..ENTRY_SCAN_LIMIT {
        let entry = unsafe { libc::readdir(stream.0) };
        if entry.is_null() {
            break;
        }
        let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
        if let Ok(name) = name.to_str()
            && name != "."
            && name != ".."
        {
            names.push(name.to_owned());
        }
    }
    names.sort_unstable();
    Ok(names)
}

struct Segment {
    data: Vec<u8>,
    offset: u64,
    truncated: bool,
}

impl Segment {
    fn read(file: &mut File, tail: bool, limit: u64) -> io::Result<Self> {
        let length = owner_metadata(file, false)?.len();
        let (offset, end) = if tail {
            (length.saturating_sub(limit), length)
        } else {
            (0, length.min(limit))
        };
        Self::from_range(file, offset, end, length)
    }

    fn from_range(file: &mut File, mut offset: u64, end: u64, length: u64) -> io::Result<Self> {
        let begins_at_record = if offset == 0 {
            file.seek(SeekFrom::Start(0))?;
            true
        } else {
            file.seek(SeekFrom::Start(offset - 1))?;
            let mut previous = [0];
            file.read_exact(&mut previous)?;
            previous[0] == b'\n'
        };
        let mut data = Vec::new();
        file.take(end - offset).read_to_end(&mut data)?;
        // A writer may still be assembling the final line.
        data.truncate(
            data.iter()
                .rposition(|byte| *byte == b'\n')
                .map_or(0, |i| i + 1),
        );
        if !begins_at_record {
            let first = data
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(data.len(), |i| i + 1);
            data.drain(..first);
            offset += first as u64;
        }
        let truncated = offset > 0 || data.len() as u64 != length;
        Ok(Self {
            data,
            offset,
            truncated,
        })
    }

    fn records(&self) -> impl Iterator<Item = (u64, Option<Value>)> + '_ {
        self.lines().map(|(position, _, record)| (position, record))
    }

    fn lines(&self) -> impl Iterator<Item = (u64, u64, Option<Value>)> + '_ {
        let mut offset = self.offset;
        self.data
            .split_inclusive(|byte| *byte == b'\n')
            .map(move |line| {
                let position = offset;
                offset += line.len() as u64;
                (position, offset, serde_json::from_slice(line).ok())
            })
    }
}

fn verify_archive(
    file: &mut File,
    provider: Provider,
    session: &str,
    workspace: &Path,
) -> Option<()> {
    let head = Segment::read(file, false, HEAD_BYTES).ok()?;
    let mut bound = false;
    let mut scope = WorkspaceScope {
        workspace,
        aliases: HashMap::new(),
    };
    for (_, record) in head.records() {
        let Some(record) = record else {
            continue;
        };
        let identity = match provider {
            Provider::Codex if record["type"] == "session_meta" => Some((
                record["payload"]["id"].as_str(),
                record["payload"]["cwd"].as_str(),
            )),
            Provider::Claude if claude_role(&record).is_some() => {
                Some((record["sessionId"].as_str(), record["cwd"].as_str()))
            }
            _ => None,
        };
        if let Some((id, cwd)) = identity {
            if id == Some(session) && scope.matches(cwd) {
                bound = true;
            } else if matches!(provider, Provider::Codex) {
                return None;
            }
        }
    }
    if bound {
        return Some(());
    }
    if provider == Provider::Claude {
        let tail = Segment::read(file, true, HEAD_BYTES).ok()?;
        return tail.records().filter_map(|(_, record)| record).any(|record| {
            claude_role(&record).is_some() && record["sessionId"] == session
                && scope.matches(record["cwd"].as_str())
        }).then_some(());
    }
    None
}

/// The index provides a label only after the archive proves its scope.
fn archive_title(
    file: &mut File,
    provider: Provider,
    session: &str,
    workspace: &Path,
    codex_titles: &HashMap<String, String>,
) -> Option<String> {
    let latest_claude_title = if provider == Provider::Claude {
        Segment::read(file, true, CLAUDE_TITLE_SCAN_BYTES)
            .ok()
            .and_then(|tail| claude_custom_title(&tail, session, workspace))
    } else {
        if let Some(title) = codex_titles.get(session) {
            return Some(title.clone());
        }
        None
    };
    if let Some(Some(title)) = latest_claude_title.as_ref() {
        return Some(title.clone());
    }
    let head = Segment::read(file, false, TITLE_HEAD_BYTES).ok()?;
    if provider == Provider::Claude
        && latest_claude_title.is_none()
        && let Some(Some(title)) = claude_custom_title(&head, session, workspace)
    {
        return Some(title);
    }
    let mut parser = MessageParser::new(provider, session, workspace);
    head.records()
        .flat_map(|(offset, record)| parser.read(offset, record.as_ref()))
        .filter(|message| message.kind == ItemKind::User)
        .find_map(|message| prompt_title(&message.text))
}

fn claude_custom_title(
    segment: &Segment,
    session: &str,
    workspace: &Path,
) -> Option<Option<String>> {
    let mut scope = WorkspaceScope {
        workspace,
        aliases: HashMap::new(),
    };
    segment.data.rsplit(|byte| *byte == b'\n').find_map(|line| {
        if !line
            .windows(b"\"custom-title\"".len())
            .any(|part| part == b"\"custom-title\"")
        {
            return None;
        }
        let record: Value = serde_json::from_slice(line).ok()?;
        if record["type"] != "custom-title"
            || record
                .get("sessionId")
                .is_some_and(|id| id.as_str() != Some(session))
            || record
                .get("cwd")
                .is_some_and(|cwd| !scope.matches(cwd.as_str()))
        {
            return None;
        }
        Some(title_line(record["customTitle"].as_str()?))
    })
}

fn prompt_title(text: &str) -> Option<String> {
    let mut text = text.trim_start();
    if text.starts_with("# AGENTS.md instructions") && text.contains("<INSTRUCTIONS>") {
        text = text.split_once("</INSTRUCTIONS>")?.1.trim_start();
    }
    if text.starts_with("<environment_context>") {
        text = text.split_once("</environment_context>")?.1.trim_start();
    }
    if text.starts_with("# Files mentioned by the user:") {
        text = text.split_once("## My request:")?.1.trim_start();
    }
    title_line(visible(text, ItemKind::User)?)
}

fn title_line(text: &str) -> Option<String> {
    let clean = text
        .trim_start()
        .lines()
        .next()?
        .trim()
        .chars()
        .filter(|ch| !ch.is_control())
        .collect::<String>();
    (!clean.is_empty()).then(|| bounded_text(&clean, TITLE_BYTES).0)
}

fn disambiguate_titles(chats: &mut [(SystemTime, CatalogChat, bool)]) {
    let mut totals = HashMap::new();
    for (_, row, _) in chats.iter() {
        *totals.entry(row.chat.title.clone()).or_insert(0usize) += 1;
    }
    let mut used = HashSet::new();
    for (updated, row, unnamed) in chats {
        let chat = &mut row.chat;
        if (*unnamed || totals[&chat.title] > 1)
            && let Ok(date) = jiff::Timestamp::try_from(*updated)
        {
            chat.title = format!("{} · {}", chat.title, date.strftime("%b %-d, %Y %H:%M UTC"));
        }
        let base = chat.title.clone();
        let mut ordinal = 2;
        while !used.insert(chat.title.clone()) {
            chat.title = format!("{base} · {ordinal}");
            ordinal += 1;
        }
    }
}

struct WorkspaceScope<'a> {
    workspace: &'a Path,
    aliases: HashMap<String, bool>,
}

impl WorkspaceScope<'_> {
    fn matches(&mut self, cwd: Option<&str>) -> bool {
        let Some(cwd) = cwd.filter(|value| value.len() <= 4096) else {
            return false;
        };
        let path = Path::new(cwd);
        if path == self.workspace {
            return true;
        }
        if let Some(result) = self.aliases.get(cwd) {
            return *result;
        }
        if self.aliases.len() >= MAX_CWD_ALIASES || !clean_absolute(path) {
            return false;
        }
        let matches = path.canonicalize().is_ok_and(|path| path == self.workspace);
        self.aliases.insert(cwd.into(), matches);
        matches
    }
}

struct MessageParser<'a> {
    provider: Provider,
    session: &'a str,
    scope: WorkspaceScope<'a>,
    codex_turn: Option<String>,
}

struct Message {
    kind: ItemKind,
    text: String,
    turn: String,
    tool_call: Option<String>,
}

impl Message {
    fn item(&self, chat: &str, offset: u64, index: usize, part: u32, text: String) -> Item {
        let base = digest(&[b"item", chat.as_bytes(), &offset.to_le_bytes()]);
        let base = if index == 0 { base } else {
            digest(&[b"block", base.as_bytes(), &(index as u64).to_le_bytes()])
        };
        Item {
            item_id: if part == 0 { base } else { format!("{base}:{part}") },
            turn_id: digest(&[b"turn", chat.as_bytes(), self.turn.as_bytes()]),
            kind: self.kind,
            text,
            tool_call_id: self.tool_call.as_ref()
                .map(|call| digest(&[b"tool", chat.as_bytes(), call.as_bytes()])),
        }
    }
}

impl<'a> MessageParser<'a> {
    fn new(provider: Provider, session: &'a str, workspace: &'a Path) -> Self {
        Self {
            provider,
            session,
            scope: WorkspaceScope {
                workspace,
                aliases: HashMap::new(),
            },
            codex_turn: None,
        }
    }

    fn for_segment(
        file: &mut File,
        offset: u64,
        provider: Provider,
        session: &'a str,
        workspace: &'a Path,
    ) -> io::Result<Self> {
        let mut parser = Self::new(provider, session, workspace);
        if provider != Provider::Codex || offset == 0 {
            return Ok(parser);
        }
        // A single turn can contain enough tool output to fill several pages.
        // Find its nearest explicit scope even when that context precedes the page.
        let lower_bound = offset.saturating_sub(TURN_SCOPE_SCAN_BYTES);
        let mut end = offset;
        while end > lower_bound {
            let start = end.saturating_sub(HISTORY_SCAN_BYTES).max(lower_bound);
            let previous = Segment::from_range(file, start, end, end)?;
            for bytes in previous.data.rsplit(|byte| *byte == b'\n') {
                let Ok(line) = std::str::from_utf8(bytes) else {
                    continue;
                };
                if !(line.contains("\"turn_context\"")
                    || line.contains("\"session_meta\"")
                    || line.contains("\"task_started\"")
                    || line.contains("\"task_complete\"")
                    || line.contains("\"turn_aborted\""))
                {
                    continue;
                }
                if let Ok(record) = serde_json::from_str::<Value>(line)
                    && parser.codex_boundary(&record)
                {
                    return Ok(parser);
                }
            }
            end = if previous.offset < end {
                previous.offset
            } else {
                start
            };
        }
        Ok(parser)
    }

    fn codex_boundary(&mut self, record: &Value) -> bool {
        let payload = &record["payload"];
        match record["type"].as_str() {
            Some("turn_context") => {
                self.codex_turn = self
                    .scope
                    .matches(payload["cwd"].as_str())
                    .then(|| payload["turn_id"].as_str())
                    .flatten()
                    .filter(|id| claude_store::is_uuid(id))
                    .map(str::to_owned);
                true
            }
            Some("session_meta") => {
                self.codex_turn = None;
                true
            }
            Some("event_msg")
                if matches!(
                    payload["type"].as_str(),
                    Some("task_started" | "task_complete" | "turn_aborted")
                ) =>
            {
                self.codex_turn = None;
                true
            }
            _ => false,
        }
    }

    fn read(&mut self, position: u64, record: Option<&Value>) -> Vec<Message> {
        let Some(record) = record else {
            self.codex_turn = None;
            return Vec::new();
        };
        match self.provider {
            Provider::Codex => self.codex_message(record).into_iter().collect(),
            Provider::Claude => self.claude_messages(record, position).unwrap_or_default(),
        }
    }

    fn codex_message(&mut self, record: &Value) -> Option<Message> {
        if self.codex_boundary(record) {
            return None;
        }
        let payload = &record["payload"];
        // Initial app/environment messages precede the explicit turn scope.
        let turn = self.codex_turn.as_ref()?.clone();
        if record["type"] != "response_item" {
            return None;
        }
        let (kind, text, tool_call) = match payload["type"].as_str()? {
            "message" => {
                let (kind, block_type) = match payload["role"].as_str()? {
                    "user" => (ItemKind::User, "input_text"),
                    "assistant" => (ItemKind::Assistant, "output_text"),
                    _ => return None,
                };
                let text = plain_blocks(&payload["content"], block_type, kind, false)?;
                (kind, text, None)
            }
            "function_call" | "custom_tool_call" => {
                let id = tool_id(&payload["call_id"])?;
                let name = payload["name"].as_str()?;
                let qualified = payload["namespace"].as_str().filter(|namespace| !namespace.is_empty())
                    .map_or_else(|| name.to_owned(), |namespace| format!("{namespace} · {name}"));
                let input = payload["arguments"].as_str().or_else(|| payload["input"].as_str());
                (ItemKind::Tool, codex_tool_text(&qualified, input), Some(id))
            }
            "function_call_output" | "custom_tool_call_output" => {
                let id = tool_id(&payload["call_id"])?;
                let output = payload["output"].as_str().map(str::to_owned).or_else(|| {
                    plain_blocks(&payload["output"], "text", ItemKind::ToolResult, false)
                })?;
                (ItemKind::ToolResult, output, Some(id))
            }
            _ => return None,
        };
        Some(Message { kind, text, turn, tool_call })
    }

    fn claude_messages(&mut self, record: &Value, position: u64) -> Option<Vec<Message>> {
        let kind = claude_role(record)?;
        if record["sessionId"].as_str() != Some(self.session)
            || !self.scope.matches(record["cwd"].as_str())
        {
            return None;
        }
        let turn = record["uuid"]
            .as_str()
            .filter(|id| claude_store::is_uuid(id))
            .map_or_else(|| position.to_string(), str::to_owned);
        let content = &record["message"]["content"];
        let emit = |kind, text, tool_call| Message { kind, text, turn: turn.clone(), tool_call };
        let Some(blocks) = content.as_array() else {
            return Some(vec![emit(kind, plain_blocks(content, "text", kind, true)?, None)]);
        };
        let result_record = kind == ItemKind::User && blocks.iter().any(|block| block["type"] == "tool_result");
        Some(blocks.iter().filter_map(|block| {
            match block["type"].as_str()? {
                "text" if !result_record => {
                    Some(emit(kind, visible(block["text"].as_str()?, kind)?.into(), None))
                }
                "tool_use" if kind == ItemKind::Assistant => {
                    let id = tool_id(&block["id"])?;
                    let name = block["name"].as_str()?;
                    let (_, details) = claude_store::transcript_tool(block);
                    Some(emit(ItemKind::Tool, tool_text(name, Some(&details)), Some(id)))
                }
                "tool_result" if kind == ItemKind::User => {
                    let id = tool_id(&block["tool_use_id"])?;
                    let (text, _) = claude_store::tool_result(block)?;
                    Some(emit(ItemKind::ToolResult, text, Some(id)))
                }
                _ => None,
            }
        }).collect())
    }
}

fn tool_id(value: &Value) -> Option<String> {
    value.as_str().filter(|id| !id.is_empty() && id.len() <= 128).map(str::to_owned)
}

fn codex_tool_text(name: &str, input: Option<&str>) -> String {
    let details = input.unwrap_or_default();
    let summary = match name {
        "exec_command" | "functions · exec_command" | "functions__exec_command" => {
            let arguments = serde_json::from_str::<Value>(details).unwrap_or(Value::Null);
            shell_summary(arguments["cmd"].as_str().unwrap_or_default()).to_owned()
        }
        "exec" | "functions · exec" | "functions__exec" => {
            let mut operations = details.split("tools.").skip(1).filter_map(|call| {
                let (tool, input) = call.split_once('(')?;
                match tool {
                    "exec_command" => {
                        let command = input.trim_start().strip_prefix('{')
                            .and_then(|input| input.trim_start().strip_prefix("cmd"))
                            .and_then(|input| input.trim_start().strip_prefix(':'))
                            .map(|input| input.trim_start().trim_start_matches(['\'', '"', '`']))
                            .unwrap_or_default();
                        Some(shell_summary(command))
                    }
                    "apply_patch" => Some("Edit files"),
                    "web__run" => Some("Look up information online"),
                    "write_stdin" => Some("Check a running command"),
                    _ => None,
                }
            });
            let first = operations.next().unwrap_or("Run an automation script");
            match operations.find(|operation| *operation != first) {
                Some(second) => format!("{first} · {second}"),
                None => first.to_owned(),
            }
        }
        _ => return tool_text(name, input),
    };
    format!("{summary}\n{}", tool_text(name, input))
}

fn shell_summary(command: &str) -> &'static str {
    let mut words = command.split_whitespace().map(|word| word.trim_end_matches(['\'', '"', '`', ',', ';']));
    match (words.next().and_then(|word| word.rsplit('/').next()), words.next()) {
        (Some("git"), Some("status")) => "Check Git status",
        (Some("git"), Some("diff")) => "Review Git changes",
        (Some("git"), Some("log" | "show")) => "Inspect Git history",
        (Some("rg" | "grep" | "find"), _) => "Search files",
        (Some("cat" | "head" | "tail"), _) => "Read files",
        (Some("ls"), _) => "List files",
        (Some("df"), _) => "Check disk space",
        (Some("cargo" | "npm"), Some("test")) => "Run tests",
        (Some("python" | "python3"), _) => "Run a Python script",
        (Some("node"), _) => "Run a JavaScript script",
        _ => "Run a shell command",
    }
}

fn tool_text(name: &str, details: Option<&str>) -> String {
    let title = name.split_whitespace().collect::<Vec<_>>().join(" ");
    let (title, _) = bounded_text(&title, TITLE_BYTES);
    details.filter(|text| !text.is_empty())
        .map_or_else(|| title.clone(), |details| format!("{title}\n{details}"))
}

fn claude_role(record: &Value) -> Option<ItemKind> {
    if record["isSidechain"] == true
        || record["isMeta"] == true
        || record["isCompactSummary"] == true
        || !record["parent_tool_use_id"].is_null()
    {
        return None;
    }
    match (
        record["type"].as_str()?,
        record["message"]["role"].as_str()?,
    ) {
        ("user", "user") => Some(ItemKind::User),
        ("assistant", "assistant") => Some(ItemKind::Assistant),
        _ => None,
    }
}

fn plain_blocks(
    content: &Value,
    block_type: &str,
    kind: ItemKind,
    allow_string: bool,
) -> Option<String> {
    if let Some(text) = content.as_str().filter(|_| allow_string) {
        return visible(text, kind).map(str::to_owned);
    }
    let blocks = content.as_array()?;
    if kind == ItemKind::User && blocks.iter().any(|block| block["type"] == "tool_result") {
        return None;
    }
    let text = blocks
        .iter()
        .filter(|block| block["type"] == block_type)
        .filter_map(|block| visible(block["text"].as_str()?, kind))
        .collect::<Vec<_>>()
        .join("\n\n");
    (!text.is_empty()).then_some(text)
}

fn visible(text: &str, kind: ItemKind) -> Option<&str> {
    const WRAPPERS: &[&str] = &[
        "<environment_context>",
        "<system-reminder>",
        "<command-",
        "<local-command-",
        "<bash-",
        "<user-prompt-submit-hook>",
        "Caveat: The messages below",
    ];
    let text = text.trim();
    if text.is_empty() || kind == ItemKind::User && WRAPPERS.iter().any(|tag| text.starts_with(tag))
    {
        return None;
    }
    Some(text)
}

fn project_tail(tail: Segment, chat_id: &str, mut parser: MessageParser<'_>) -> (Vec<Item>, bool) {
    let mut selected = VecDeque::new();
    let mut used = 0;
    let mut truncated = tail.truncated;
    for (offset, record) in tail.records() {
        for (index, message) in parser.read(offset, record.as_ref()).into_iter().enumerate() {
            let (text, clipped) = bounded_text(&message.text, ITEM_BYTES);
            truncated |= clipped;
            // Account for JSON escaping and Protobuf fields.
            let cost = text.len() * 6 + 512;
            while used + cost > SNAPSHOT_WIRE_BUDGET {
                let Some((_, evicted)) = selected.pop_front() else { break };
                used -= evicted;
                truncated = true;
            }
            used += cost;
            selected.push_back((message.item(chat_id, offset, index, 0, text), cost));
        }
    }
    (
        selected.into_iter().map(|(item, _)| item).collect(),
        truncated,
    )
}

fn bounded_text(text: &str, limit: usize) -> (String, bool) {
    if text.len() <= limit {
        (text.to_owned(), false)
    } else {
        let end = text.floor_char_boundary(limit - '…'.len_utf8());
        (format!("{}…", &text[..end]), true)
    }
}

fn digest(fields: &[&[u8]]) -> String {
    let mut hash = Sha256::new();
    for field in fields {
        hash.update((field.len() as u64).to_le_bytes());
        hash.update(field);
    }
    format!("{:x}", hash.finalize())
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;
    use uuid::Uuid;

    const A: &str = "00000000-0000-4000-8000-000000000001";
    const B: &str = "00000000-0000-4000-8000-000000000002";
    const C: &str = "00000000-0000-4000-8000-000000000003";
    const D: &str = "00000000-0000-4000-8000-000000000004";

    #[test]
    fn codex_execution_rows_show_the_action_and_keep_the_original_input() {
        let script = r#"await tools.exec_command({cmd: 'rg private-pattern'}); await tools.apply_patch(patch);"#;
        assert_eq!(codex_tool_text("functions · exec", Some(script)),
            format!("Search files · Edit files\nfunctions · exec\n{script}"));
        let command = r#"{"cmd":"git status"}"#;
        assert_eq!(codex_tool_text("exec_command", Some(command)),
            format!("Check Git status\nexec_command\n{command}"));
        let unknown = "await runWithEnvironment();";
        assert_eq!(codex_tool_text("exec", Some(unknown)), format!("Run an automation script\nexec\n{unknown}"));
        assert_eq!(codex_tool_text("other · exec", Some(unknown)), format!("other · exec\n{unknown}"));
    }

    struct Fixture {
        root: PathBuf,
        home: PathBuf,
        allowed: PathBuf,
        outside: PathBuf,
    }

    impl Fixture {
        fn new() -> io::Result<Self> {
            let root = std::env::temp_dir()
                .canonicalize()?
                .join(format!("kraken-native-history-{}", Uuid::new_v4()));
            let fixture = Self {
                home: root.join("home"),
                allowed: root.join("allowed"),
                outside: root.join("outside"),
                root,
            };
            for path in [&fixture.home, &fixture.allowed, &fixture.outside] {
                fs::create_dir_all(path)?;
            }
            Ok(fixture)
        }

        fn codex(&self, id: &str) -> PathBuf {
            self.home.join(format!(
                ".codex/sessions/2026/12/01/rollout-2026-12-01T11-12-13-{id}.jsonl"
            ))
        }

        fn claude(&self, namespace: &Path, id: &str) -> PathBuf {
            claude_store::session_file(&self.home.join(".claude/projects"), namespace, id)
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn write_lines(path: &Path, values: &[Value]) -> io::Result<()> {
        fs::create_dir_all(path.parent().unwrap())?;
        let mut out = File::create(path)?;
        for value in values {
            writeln!(out, "{value}")?;
        }
        Ok(())
    }

    #[test]
    fn pages_original_history_with_long_text_and_scoped_cursors() -> io::Result<()> {
        let fixture = Fixture::new()?;
        let long_answer = "A message with Unicode 🙂. ".repeat(3500);
        let file = fixture.claude(&fixture.allowed, A);
        write_lines(
            &file,
            &[
                claude_text(&fixture.allowed, A, A, "user", json!("first saved message")),
                claude_text(
                    &fixture.outside,
                    A,
                    B,
                    "assistant",
                    json!("private other-workspace text"),
                ),
                claude_text(
                    &fixture.allowed,
                    A,
                    C,
                    "assistant",
                    json!(long_answer.trim()),
                ),
                claude_text(&fixture.allowed, A, D, "user", json!("last saved message")),
            ],
        )?;
        let history = NativeHistory::new(&fixture.home)?;
        let chat_id = Provider::Claude.chat_id(&fixture.allowed, "fixture", A);
        let mut source = history
            .open(&fixture.allowed, "fixture", &chat_id, &fixture.allowed)?
            .expect("original chat exists")
            .source;
        let mut pages = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let (entries, next) = source.history_page(cursor.as_deref())?;
            pages.push(entries);
            if let Some(next) = next {
                assert_ne!(cursor.as_deref(), Some(next.as_str()));
                cursor = Some(next);
                assert!(pages.len() < 100, "cursor did not progress");
            } else {
                break;
            }
        }
        let items = pages.into_iter().rev().flatten().collect::<Vec<_>>();
        assert_eq!(items.first().unwrap().text, "first saved message");
        assert_eq!(items.last().unwrap().text, "last saved message");
        assert_eq!(
            items[1..items.len() - 1]
                .iter()
                .map(|item| item.text.as_str())
                .collect::<String>(),
            long_answer.trim(),
        );
        assert!(
            source
                .history_page(Some("cursor from another archive"))
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn recovers_codex_turn_scope_before_large_tool_output_without_crossing_workspaces()
    -> io::Result<()> {
        let fixture = Fixture::new()?;
        let log = fixture.codex(A);
        let large_record = json!({
            "type":"response_item",
            "payload":{"type":"function_call_output","output":"x".repeat(HISTORY_SCAN_BYTES as usize + 1024)}
        });
        write_lines(
            &log,
            &[
                codex_meta(&fixture.allowed, A),
                codex_context(&fixture.allowed, B),
                large_record.clone(),
                codex_text(
                    "assistant",
                    "output_text",
                    "Visible after a large tool result",
                ),
                codex_context(&fixture.outside, C),
                large_record,
                codex_text(
                    "assistant",
                    "output_text",
                    "Private text with a different workspace",
                ),
            ],
        )?;
        let history = NativeHistory::new(&fixture.home)?;
        let chat_id = Provider::Codex.chat_id(&fixture.allowed, "fixture", A);
        let opened = history
            .open(&fixture.allowed, "fixture", &chat_id, &fixture.allowed)?
            .expect("verified original archive");
        assert!(
            opened.items.is_empty(),
            "latest out-of-scope turn was projected"
        );
        let mut source = opened.source;
        let (latest, mut before) = source.history_page(None)?;
        assert!(latest.is_empty());
        let mut historical = Vec::new();
        for _ in 0..6 {
            let Some(cursor) = before else { break };
            let (items, next) = source.history_page(Some(&cursor))?;
            historical.extend(items);
            before = next;
        }
        assert_eq!(historical.len(), 1);
        assert_eq!(historical[0].text, "Visible after a large tool result");
        Ok(())
    }

    fn codex_meta(cwd: &Path, id: &str) -> Value {
        json!({"type":"session_meta","payload":{"cwd":cwd,"id":id}})
    }

    fn codex_context(cwd: &Path, id: &str) -> Value {
        json!({"type":"turn_context","payload":{"cwd":cwd,"turn_id":id}})
    }

    fn codex_text(role: &str, text_type: &str, text: &str) -> Value {
        json!({"type":"response_item","payload":{"type":"message","role":role,
            "content":[{"type":text_type,"text":text}]}})
    }

    fn claude_text(cwd: &Path, id: &str, uuid: &str, role: &str, content: Value) -> Value {
        json!({"type":role,"sessionId":id,"cwd":cwd,"uuid":uuid,
            "message":{"role":role,"content":content}})
    }

    #[test]
    fn codex_titles_reuse_persisted_names_and_fall_back_beyond_startup_context() -> io::Result<()> {
        let fixture = Fixture::new()?;
        let bootstrap = "# AGENTS.md instructions for /fixture\n\n<INSTRUCTIONS>Shared fixture instructions</INSTRUCTIONS>";
        let rollout = |workspace: &Path, id, prompt| {
            write_lines(
                &fixture.codex(id),
                &[
                    codex_meta(workspace, id),
                    json!({"type":"response_item","payload":{
                        "type":"function_call_output", "output": "X".repeat(145 * 1024)
                    }}),
                    codex_context(workspace, id),
                    codex_text("user", "input_text", bootstrap),
                    codex_text("user", "input_text", prompt),
                ],
            )
        };
        rollout(&fixture.allowed, A, "Original task")?;
        rollout(&fixture.allowed, B, "Independent task")?;
        rollout(&fixture.outside, C, "Unshared task")?;
        let index = fixture.home.join(".codex/session_index.jsonl");
        write_lines(
            &index,
            &[
                json!({"id":A,"thread_name":"Old title","updated_at":"2026-12-01T00:00:00Z"}),
                json!({"id":A,"thread_name":"Renamed on Mac","updated_at":"2026-12-01T00:00:01Z"}),
                json!({"id":C,"thread_name":"Unshared label","updated_at":"2026-12-01T00:00:01Z"}),
            ],
        )?;
        let history = NativeHistory::new(&fixture.home)?;
        let list = || history.list(&fixture.allowed, "fixture", &fixture.allowed);
        let titles = list()?
            .into_iter()
            .map(|chat| chat.title)
            .collect::<HashSet<_>>();
        assert_eq!(
            titles,
            HashSet::from([
                "Codex · Renamed on Mac".into(),
                "Codex · Independent task".into(),
            ])
        );

        let mut index_file = OpenOptions::new().append(true).open(&index)?;
        writeln!(
            index_file,
            "{}",
            json!({"id":A,"thread_name":"Newest title"})
        )?;
        let id = Provider::Codex.chat_id(&fixture.allowed, "fixture", A);
        let renamed = list()?.into_iter().find(|chat| chat.chat_id == id).unwrap();
        assert_eq!(renamed.title, "Codex · Newest title");
        let open = history
            .open(&fixture.allowed, "fixture", &id, &fixture.allowed)?
            .unwrap();
        assert_eq!(open.chat.title, renamed.title);

        // Missing, cleared, or unreadable metadata can only change the label.
        writeln!(index_file, "{}", json!({"id":A,"thread_name":""}))?;
        let cleared = list()?.into_iter().find(|chat| chat.chat_id == id).unwrap();
        assert_eq!(cleared.title, "Codex · Original task");
        Ok(())
    }

    #[test]
    fn claude_only_uses_the_latest_matching_custom_title() -> io::Result<()> {
        let fixture = Fixture::new()?;
        let file = fixture.claude(&fixture.allowed, A);
        write_lines(
            &file,
            &[
                claude_text(
                    &fixture.allowed,
                    A,
                    A,
                    "user",
                    json!("Initial Claude prompt"),
                ),
                json!({"type":"custom-title","customTitle":"Earlier", "sessionId":A}),
                json!({"type":"custom-title","customTitle":"Latest\nExtra", "sessionId":A}),
                json!({"type":"custom-title","customTitle":"Other UUID", "sessionId":B}),
                json!({"type":"custom-title","customTitle":"Other workspace", "cwd": fixture.outside}),
            ],
        )?;
        let history = NativeHistory::new(&fixture.home)?;
        let chat = history
            .list(&fixture.allowed, "fixture", &fixture.allowed)?
            .pop()
            .unwrap();
        assert_eq!(chat.title, "Claude · Latest");
        let open = || history.open(&fixture.allowed, "fixture", &chat.chat_id, &fixture.allowed);
        assert_eq!(open()?.unwrap().chat.title, chat.title);

        let mut file = OpenOptions::new().append(true).open(&file)?;
        writeln!(
            file,
            "{}",
            json!({"type":"custom-title", "customTitle":"", "sessionId": A})
        )?;
        assert_eq!(
            open()?.unwrap().chat.title,
            "Claude · Initial Claude prompt"
        );
        Ok(())
    }

    #[test]
    fn preserves_named_chat_and_adds_activity_context_to_duplicates() {
        let fixture = |id, title: &str| CatalogChat {
            chat: Chat {
                chat_id: id,
                project_id: "fixture".into(),
                title: title.into(),
                read_only: true,
                execution: None,
            },
            identity: None,
        };
        let date = UNIX_EPOCH + Duration::from_secs(1_796_252_400);
        let mut rows = [
            (date, fixture(A.into(), "Codex · Same name"), false),
            (date, fixture(B.into(), "Codex · Same name"), false),
            (date, fixture(C.into(), "Codex chat"), true),
            (date, fixture(D.into(), "Claude · Independent"), false),
        ];
        disambiguate_titles(&mut rows);
        assert_eq!(rows[0].1.chat.title, "Codex · Same name · Dec 2, 2026 23:00 UTC");
        assert!(rows[1].1.chat.title.ends_with(" · 2"));
        assert!(rows[2].1.chat.title.contains("UTC"));
        assert_eq!(rows[3].1.chat.title, "Claude · Independent");
        assert_eq!(rows[0].1.chat.chat_id, A);
    }

    #[test]
    fn catalog_cache_expires_and_never_replaces_open_scope_checks() -> io::Result<()> {
        let fixture = Fixture::new()?;
        let alias = fixture.root.join("allowed-alias");
        let other_alias = fixture.root.join("other-alias");
        symlink(&fixture.allowed, &alias)?;
        symlink(&fixture.allowed, &other_alias)?;
        let path = fixture.claude(&alias, A);
        let write_prompt =
            |cwd, text| write_lines(&path, &[claude_text(cwd, A, A, "user", json!(text))]);
        write_prompt(&alias, "Original prompt")?;
        write_lines(
            &fixture.claude(&other_alias, B),
            &[claude_text(
                &other_alias,
                B,
                C,
                "user",
                json!("Other namespace"),
            )],
        )?;
        let history = NativeHistory::new(&fixture.home)?;
        let rows = history.list(&fixture.allowed, "demo", &alias)?;
        let original = &rows[0];
        assert_eq!(original.title, "Claude · Original prompt");
        let unrelated = history.list(&fixture.allowed, "demo", &other_alias)?;
        assert_eq!(unrelated[0].title, "Claude · Other namespace");
        let other_project = history.list(&fixture.allowed, "other", &alias)?;
        assert_ne!(other_project[0].chat_id, original.chat_id);
        assert_eq!(other_project[0].project_id, "other");
        assert!(
            history
                .list(&fixture.outside, "demo", &fixture.outside)?
                .is_empty()
        );

        write_prompt(&alias, "Updated prompt")?;
        assert_eq!(
            history.list(&fixture.allowed, "demo", &alias)?[0].title,
            original.title
        );
        let open = || history.open(&fixture.allowed, "demo", &original.chat_id, &alias);
        assert_eq!(open()?.unwrap().items[0].text, "Updated prompt");
        write_prompt(&fixture.outside, "Unshared prompt")?;
        assert!(open()?.is_none());

        let scope = CatalogScope {
            workspace: fixture.allowed.clone(),
            namespace: alias.clone(),
            project_id: "demo".into(),
        };
        history.catalogs.lock().unwrap()[&scope]
            .lock()
            .unwrap()
            .loaded_at = Instant::now().checked_sub(CATALOG_CACHE_TTL);
        assert!(history.list(&fixture.allowed, "demo", &alias)?.is_empty());

        fs::remove_file(&alias)?;
        symlink(&fixture.outside, &alias)?;
        assert!(history.list(&fixture.allowed, "other", &alias).is_err());
        Ok(())
    }

    #[test]
    fn private_catalog_reports_fresh_execution_state_with_a_stable_key() -> io::Result<()> {
        use kraken::client_protocol::{Reply, ServerFrame, Version};
        use kraken::codex_handoff_store::Transfer;
        use kraken::engine::CodexCatalogHandoff;
        use kraken::sync_proto::{decode_server_frame, encode_server_frame};

        let source = Fixture::new()?;
        let destination = Fixture::new()?;
        for fixture in [&source, &destination] {
            write_lines(&fixture.codex(A), &[
                codex_meta(&fixture.allowed, A),
                codex_text("user", "input_text", "Saved chat for handoff"),
            ])?;
        }
        let history = NativeHistory::new(&source.home)?;
        let list = || history.list(&source.allowed, "source", &source.allowed);
        let source_row = list()?.remove(0);
        let execution = source_row.execution.unwrap();
        assert_eq!(execution.state, CodexCatalogHandoff::Local);
        assert!(!execution.key.contains(A));

        let imported = destination.home.join(".codex/.kraken-chat-imports").join(A);
        fs::create_dir_all(&imported)?;
        let receiver = NativeHistory::new(&destination.home)?;
        let destination_rows = || receiver.list(&destination.allowed, "destination", &destination.allowed);
        let row = destination_rows()?.remove(0);
        assert_ne!(row.chat_id, source_row.chat_id);
        assert_eq!(row.execution.unwrap(), ChatExecution {
            key: execution.key.clone(), state: CodexCatalogHandoff::PendingPublication,
        });
        fs::hard_link(destination.codex(A), imported.join("rollout.jsonl"))?;
        receiver.invalidate_catalog("destination");
        assert!(destination_rows()?.is_empty());
        File::create(imported.join("published"))?;
        receiver.invalidate_catalog("destination");
        assert_eq!(destination_rows()?.remove(0).execution, Some(execution.clone()));
        assert!(receiver.open(&destination.allowed, "destination", &row.chat_id, &destination.allowed)?.is_some());
        fs::hard_link(destination.codex(A), destination.outside.join("unexpected-link.jsonl"))?;
        assert!(receiver.open(&destination.allowed, "destination", &row.chat_id, &destination.allowed)?.is_none());

        let fences = Fences::for_profile(&source.home.join(".codex"));
        fences.commit(Transfer {
            thread: A.into(),
            id: B.into(),
            provider: "openai".into(),
            source_workspace: source.allowed.clone(),
            source_epoch: C.into(),
            destination_owner: "fixture-owner".into(),
            destination_workspace: destination.allowed.clone(),
            destination_epoch: D.into(),
            manifest_sha256: [5; 32],
            destination_key: None,
            control: None,
        })?;
        let chats = list()?;
        assert_eq!(chats[0].execution, Some(ChatExecution {
            key: execution.key, state: CodexCatalogHandoff::Released,
        }));
        let result = ServerFrame::Reply {
            version: Version::V1,
            request_id: "linked-catalog".into(),
            result: Reply::Chats { chats, next_cursor: None },
        };
        assert_eq!(decode_server_frame(&encode_server_frame(&result)), Some(result));
        Ok(())
    }

    #[test]
    fn catalog_cache_keeps_its_workspace_limit() -> io::Result<()> {
        let fixture = Fixture::new()?;
        let history = NativeHistory::new(&fixture.home)?;
        for index in 0..=CATALOG_CACHE_LIMIT {
            let project = format!("project-{index}");
            assert!(
                history
                    .list(&fixture.allowed, &project, &fixture.allowed)?
                    .is_empty()
            );
        }
        assert_eq!(history.catalogs.lock().unwrap().len(), CATALOG_CACHE_LIMIT);
        Ok(())
    }

    #[test]
    fn claude_tool_calls_and_results_keep_their_order_and_pairing_in_live_and_saved_history() -> io::Result<()> {
        let fixture = Fixture::new()?;
        let path = fixture.claude(&fixture.allowed, A);
        write_lines(&path, &[
            claude_text(&fixture.allowed, A, A, "user", json!("Run the fixture")),
            claude_text(&fixture.allowed, A, B, "assistant", json!([
                {"type":"text","text":"Starting the command."},
                {"type":"tool_use","name":"Bash","id":"tool_fixture","input":{"command":"printf fixture"}},
                {"type":"thinking","thinking":"hidden fixture"},
                {"type":"text","text":"The command was sent."}
            ])),
            claude_text(&fixture.allowed, A, C, "user", json!([
                {"type":"tool_result","tool_use_id":"tool_fixture","content":"fixture output"}
            ])),
            claude_text(&fixture.allowed, A, D, "assistant", json!("Done.")),
        ])?;
        let history = NativeHistory::new(&fixture.home)?;
        let rows = history.list(&fixture.allowed, "owner", &fixture.allowed)?;
        let mut transcript = history
            .open(&fixture.allowed, "owner", &rows[0].chat_id, &fixture.allowed)?
            .expect("cataloged Claude transcript");
        let items = &transcript.items;
        assert_eq!(items.iter().map(|item| item.kind).collect::<Vec<_>>(), [
            ItemKind::User, ItemKind::Assistant, ItemKind::Tool, ItemKind::Assistant,
            ItemKind::ToolResult, ItemKind::Assistant,
        ]);
        assert_eq!(items[2].text, "Bash\nprintf fixture");
        assert!(items[2].tool_call_id.is_some());
        assert_eq!(items[4].tool_call_id, items[2].tool_call_id);
        assert_eq!(items[4].text, "fixture output");
        assert_eq!(transcript.source.history_page(None)?.0, *items);
        Ok(())
    }

    #[test]
    fn codex_uses_exact_session_and_turn_scope_and_projects_only_visible_text() -> io::Result<()> {
        let fixture = Fixture::new()?;
        let alias = fixture.root.join("allowed-alias");
        symlink(&fixture.allowed, &alias)?;
        write_lines(
            &fixture.codex(A),
            &[
                codex_meta(&alias, A),
                codex_text("user", "input_text", "synthetic environment request"),
                codex_context(&fixture.outside, B),
                codex_text("user", "input_text", "foreign prompt"),
                codex_text("assistant", "output_text", "foreign answer"),
                codex_context(&alias, C),
                codex_text("user", "input_text", "Safe prompt"),
                codex_text("developer", "input_text", "private config"),
                codex_text("assistant", "reasoning", "private reasoning"),
                json!({"type":"response_item","payload":{"type":"function_call_output","output":"raw tool output"}}),
                codex_text("assistant", "output_text", "Safe answer"),
                json!({"type":"event_msg","payload":{"type":"task_complete","turn_id":C}}),
                codex_text("assistant", "output_text", "after end of scope"),
            ],
        )?;
        write_lines(&fixture.codex(B), &[codex_meta(&fixture.outside, B)])?;
        write_lines(&fixture.codex(C), &[codex_meta(&fixture.allowed, D)])?;

        let history = NativeHistory::new(&fixture.home)?;
        let rows = history.list(&fixture.allowed, "demo", &fixture.allowed)?;
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert!(row.read_only);
        assert!(row.chat_id.starts_with("native:demo:codex:"));
        assert!(!row.chat_id.contains(A));
        assert_eq!(row.title, "Codex · Safe prompt");
        let open = || {
            history
                .open(&fixture.allowed, "demo", &row.chat_id, &fixture.allowed)
                .map(|transcript| transcript.expect("cataloged transcript"))
        };
        let mut transcript = open()?;
        assert_eq!(transcript.target.thread, A);
        assert_eq!(transcript.target.workspace, fixture.allowed);
        assert_eq!(transcript.target.model_prefix, "openai/");
        assert_eq!(
            transcript
                .items
                .iter()
                .map(|item| item.text.as_str())
                .collect::<Vec<_>>(),
            ["Safe prompt", "Safe answer"]
        );
        assert_eq!(transcript.items[0].kind, ItemKind::User);
        assert_eq!(transcript.items[1].kind, ItemKind::Assistant);
        assert_eq!(transcript.items[0].turn_id, transcript.items[1].turn_id);
        assert_eq!(transcript.items, open()?.items);
        assert!(
            history
                .open(
                    &fixture.allowed,
                    "elsewhere",
                    &row.chat_id,
                    &fixture.allowed
                )?
                .is_none()
        );
        assert!(
            history
                .open(&fixture.outside, "demo", &row.chat_id, &fixture.outside)?
                .is_none()
        );
        assert!(transcript.source.refresh()?.is_none());
        let mut file = OpenOptions::new().append(true).open(fixture.codex(A))?;
        writeln!(file, "{}", codex_context(&fixture.allowed, D))?;
        writeln!(
            file,
            "{}",
            codex_text("assistant", "output_text", "Live reply")
        )?;
        let (items, _) = transcript
            .source
            .refresh()?
            .expect("updated native transcript");
        assert_eq!(items.last().unwrap().text, "Live reply");
        Ok(())
    }

    #[test]
    fn claude_accepts_declared_alias_and_rejects_private_rows_and_unsafe_files() -> io::Result<()> {
        let fixture = Fixture::new()?;
        let alias = fixture.root.join("other-slug");
        symlink(&fixture.allowed, &alias)?;
        let path = fixture.claude(&alias, A);
        write_lines(
            &path,
            &[
                claude_text(&fixture.outside, A, B, "user", json!("foreign prompt")),
                claude_text(&alias, A, A, "user", json!("Native prompt")),
                claude_text(
                    &alias,
                    A,
                    B,
                    "user",
                    json!([{
                "type":"tool_result","content":"private result"
            }, {"type":"text","text":"tool wrapper"}]),
                ),
                claude_text(
                    &fixture.allowed,
                    A,
                    C,
                    "assistant",
                    json!([
                        {"type":"thinking","thinking":"private reasoning"},
                        {"type":"tool_use","input":{"command":"private command"}},
                        {"type":"text","text":"Native reply"}
                    ]),
                ),
                claude_text(&alias, C, D, "assistant", json!("wrong session")),
                claude_text(&fixture.outside, A, D, "assistant", json!("foreign reply")),
            ],
        )?;
        let external_a = fixture.outside.join("symlink-source.jsonl");
        write_lines(
            &external_a,
            &[claude_text(&alias, B, B, "user", json!("symlink secret"))],
        )?;
        symlink(&external_a, fixture.claude(&alias, B))?;
        let external_b = fixture.outside.join("hardlink-source.jsonl");
        write_lines(
            &external_b,
            &[claude_text(&alias, C, C, "user", json!("hardlink secret"))],
        )?;
        fs::hard_link(&external_b, fixture.claude(&alias, C))?;

        let history = NativeHistory::new(&fixture.home)?;
        assert!(
            history
                .list(&fixture.allowed, "owner", &fixture.allowed)?
                .is_empty()
        );
        assert!(
            history
                .list(&fixture.allowed, "owner", &fixture.outside)
                .is_err()
        );
        let rows = history.list(&fixture.allowed, "owner", &alias)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].title, "Claude · Native prompt");
        assert!(rows[0].chat_id.starts_with("native:owner:claude:"));
        let transit = history
            .open(&fixture.allowed, "owner", &rows[0].chat_id, &alias)?
            .unwrap();
        assert_eq!(
            transit
                .items
                .iter()
                .map(|item| item.text.as_str())
                .collect::<Vec<_>>(),
            ["Native prompt", "Native reply"]
        );
        Ok(())
    }

    #[test]
    fn truncated_history_keeps_bounded_complete_lines_and_stable_items() -> io::Result<()> {
        let fixture = Fixture::new()?;
        let path = fixture.claude(&fixture.allowed, A);
        let initial = claude_text(&fixture.allowed, A, A, "user", json!("Initial prompt"));
        write_lines(&path, &[initial])?;
        let mut file = OpenOptions::new().append(true).open(&path)?;
        for _ in 0..(TAIL_BYTES / 4096 + 1) {
            writeln!(
                file,
                "{}",
                json!({"type":"data-flow-records","value":"x".repeat(4096)})
            )?;
        }
        writeln!(
            file,
            "{}",
            claude_text(&fixture.allowed, A, B, "user", json!("Recent prompt"))
        )?;
        writeln!(
            file,
            "{}",
            claude_text(
                &fixture.allowed,
                A,
                C,
                "assistant",
                json!("🦀".repeat(ITEM_BYTES))
            )
        )?;
        write!(file, "{{\"type\":\"assistant\",\"message\":\"unfinished")?;
        let history = NativeHistory::new(&fixture.home)?;
        let rows = history.list(&fixture.allowed, "demo", &fixture.allowed)?;
        let chat_id = &rows[0].chat_id;
        let transcript = history
            .open(&fixture.allowed, "demo", chat_id, &fixture.allowed)?
            .unwrap();
        assert!(transcript.truncated);
        assert_eq!(transcript.items.len(), 2);
        assert_eq!(transcript.items[0].text, "Recent prompt");
        assert!(transcript.items[1].text.ends_with('…'));
        assert!(transcript.items[1].text.len() <= ITEM_BYTES);
        assert_eq!(
            transcript.items,
            history
                .open(&fixture.allowed, "demo", chat_id, &fixture.allowed)?
                .unwrap()
                .items
        );
        Ok(())
    }
}
