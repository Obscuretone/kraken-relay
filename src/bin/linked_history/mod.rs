use super::*;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use kraken::client_protocol::{ChatExecution, ItemKind};
use kraken::engine::{CodexCatalogHandoff, ThreadCursor, ThreadQuery, ThreadSummary};
use serde::{Deserialize, Serialize};

const PROJECT_CURSOR_LIMIT: usize = 4096;
const HISTORY_PAGE_BYTES: usize = 48 * 1024;
const ITEM_BYTES: usize = 4096;

fn row_chat(
    project: &str, workspace: &Path, row: ThreadSummary, state: Option<CodexCatalogHandoff>,
) -> Option<(Chat, Target)> {
    let vendor = if kraken::claude_store::is_thread(&row.id) { ChatVendor::Anthropic } else { ChatVendor::OpenAi };
    let (mut chat, target) = created_chat(project, workspace, vendor, &row.id)?;
    let execution = native_history::execution_key_for_thread(&row.id).map(|key| ChatExecution {
        key,
        state: state.unwrap_or(CodexCatalogHandoff::Local),
    });
    chat.title = row.title;
    chat.read_only = execution.as_ref().is_some_and(|value| value.state != CodexCatalogHandoff::Local);
    chat.execution = execution;
    Some((chat, target))
}

pub(super) async fn catalog(
    desktop: &DesktopClient, workspace: &Path, project: &str, cursor: Option<&str>,
) -> Result<(Vec<(Chat, Target)>, Option<String>), CommandError> {
    let cursor = cursor.map(decode::<ThreadCursor>).transpose()?;
    let engine = desktop.hello().await.map_err(desktop_error)?;
    let page = desktop.catalog(&engine, ThreadQuery {
        workspace: workspace.to_owned(), search: String::new(), archived: false, pinned_only: false, cursor,
    }).await.map_err(desktop_error)?;
    let rows = page.rows.into_iter().filter_map(|row| {
        let state = page.codex_handoffs.get(&row.id).copied().or(row.codex_handoff);
        row_chat(project, workspace, row, state)
    }).collect();
    let next = page.next.as_ref().map(encode).transpose()?;
    Ok((rows, next))
}

pub(super) async fn resolve(
    desktop: &DesktopClient, scope: &NativeScope,
) -> Result<(Chat, Target), CommandError> {
    let mut cursors = HashSet::new();
    let mut cursor = None;
    tokio::time::timeout(NATIVE_OPERATION_TIMEOUT, async {
        loop {
            let (rows, next) = catalog(desktop, &scope.workspace, &scope.project_id, cursor.as_deref()).await?;
            if let Some(chat) = rows.into_iter().find(|(row, _)| row.chat_id == scope.chat_id) {
                return Ok(chat);
            }
            let Some(next) = next else { return Err(CHAT_NOT_FOUND); };
            if !cursors.insert(next.clone()) { return Err(HISTORY_UNAVAILABLE); }
            cursor = Some(next);
        }
    }).await.map_err(|_| HISTORY_UNAVAILABLE)?
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct HistoryCursor {
    owner: Option<String>,
    end: Option<usize>,
    fingerprint: Option<String>,
}

pub(super) async fn history(
    desktop: &DesktopClient, engine: &str, target: &Target, chat_id: &str, before: Option<&str>,
    reserved_draft: bool,
) -> Result<(Vec<Item>, Option<String>), CommandError> {
    let cursor = before.map(decode::<HistoryCursor>).transpose()?.unwrap_or_default();
    let page = match desktop.history(engine, target, cursor.owner.clone()).await {
        Ok(page) => page,
        Err(DesktopFailure::Unavailable) if reserved_draft => return Err(CHAT_NOT_FOUND),
        Err(error) => return Err(desktop_error(error)),
    };
    let mut occurrences = HashMap::new();
    let mut items = Vec::new();
    for entry in page.entries {
        let kind = match entry.role.as_str() {
            "You" => ItemKind::User,
            "Codex" | "Claude" => ItemKind::Assistant,
            "Command" | "Tool" => ItemKind::Tool,
            "Result" | "Tool error" | "Command status" => ItemKind::ToolResult,
            _ => ItemKind::Status,
        };
        let mut text = entry.text;
        for filename in entry.images.iter().chain(&entry.files).filter_map(|path| path.file_name()) {
            text.push_str("\n");
            text.push_str(&filename.to_string_lossy());
        }
        let mut remaining = text.as_str();
        while !remaining.is_empty() {
            let end = remaining.floor_char_boundary(remaining.len().min(ITEM_BYTES));
            let (text, rest) = remaining.split_at(end);
            remaining = rest;
            let hash = hash_parts(&[chat_id, cursor.owner.as_deref().unwrap_or_default(), &entry.role,
                entry.tool_call_id.as_deref().unwrap_or_default(), text]);
            let occurrence = occurrences.entry(hash.clone()).or_insert(0);
            *occurrence += 1;
            items.push(Item {
                item_id: format!("{hash}-{occurrence}"),
                turn_id: entry.saved_prompt.as_ref().map(|prompt| prompt.turn.clone()).unwrap_or_else(|| hash.clone()),
                kind, text: text.to_owned(), tool_call_id: entry.tool_call_id.clone(),
            });
        }
    }
    let end = cursor.end.unwrap_or(items.len());
    if end > items.len() {
        return Err(HISTORY_UNAVAILABLE);
    }
    if let Some(expected) = cursor.fingerprint
        && items.get(end).is_none_or(|item| item.item_id != expected)
    {
        return Err(HISTORY_UNAVAILABLE);
    }
    let mut start = end;
    let mut bytes = 0;
    while start > 0 {
        let cost = items[start - 1].text.len() * 6 + 768;
        if bytes + cost > HISTORY_PAGE_BYTES { break; }
        bytes += cost;
        start -= 1;
    }
    let next = if start > 0 {
        Some(HistoryCursor { owner: cursor.owner, end: Some(start), fingerprint: Some(items[start].item_id.clone()) })
    } else {
        page.next.map(|owner| HistoryCursor { owner: Some(owner), end: None, fingerprint: None })
    };
    Ok((items.drain(start..end).collect(), next.as_ref().map(encode).transpose()?))
}

fn hash_parts(parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    for value in parts {
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value.as_bytes());
    }
    format!("{:x}", hash.finalize())
}

fn encode(value: &impl Serialize) -> Result<String, CommandError> {
    let bytes = serde_json::to_vec(value).map_err(|_| HISTORY_UNAVAILABLE)?;
    let encoded = URL_SAFE_NO_PAD.encode(bytes);
    if encoded.len() > PROJECT_CURSOR_LIMIT { return Err(HISTORY_UNAVAILABLE); }
    Ok(encoded)
}

fn decode<T: serde::de::DeserializeOwned>(cursor: &str) -> Result<T, CommandError> {
    let invalid = (ErrorCode::InvalidRequest, "Invalid linked chat cursor.");
    if cursor.len() > PROJECT_CURSOR_LIMIT { return Err(invalid); }
    let bytes = URL_SAFE_NO_PAD.decode(cursor).map_err(|_| invalid)?;
    serde_json::from_slice(&bytes).map_err(|_| invalid)
}
