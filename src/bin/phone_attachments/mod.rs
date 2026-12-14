use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use kraken::desktop_bridge::attachment;
use std::fs::{File, OpenOptions};
use std::io::{Seek, Write};
use std::os::unix::fs::OpenOptionsExt;

const CHUNK_BYTES: usize = 24 * 1024;
const BATCH_BYTES: u64 = 32 * 1024 * 1024;
const INVALID_UPLOAD: CommandError = (
    ErrorCode::InvalidRequest,
    "Invalid or oversized attachment.",
);
const MISSING_UPLOAD: CommandError = (
    ErrorCode::Conflict,
    "The attachment upload expired. Send again to upload the files.",
);
const STORAGE_ERROR: CommandError = (
    ErrorCode::Unavailable,
    "The attachment could not be saved on the chat host.",
);

#[derive(Default)]
pub(super) struct Uploads {
    engine: String,
    pending: Option<Pending>,
    saved: HashMap<String, PathBuf>,
    total: u64,
}

struct Pending {
    id: String,
    name: String,
    size: u64,
    received: u64,
    file: File,
}

pub(super) struct Chunk {
    pub id: String,
    pub name: String,
    pub size: u64,
    pub offset: u64,
    pub data: String,
}

impl Uploads {
    fn append(&mut self, chunk: Chunk) -> Result<Option<Pending>, CommandError> {
        if chunk.data.len() > CHUNK_BYTES.div_ceil(3) * 4 {
            return Err(INVALID_UPLOAD);
        }
        let data = STANDARD.decode(&chunk.data).map_err(|_| INVALID_UPLOAD)?;
        if (data.is_empty() && chunk.size != 0)
            || chunk
                .offset
                .checked_add(data.len() as u64)
                .is_none_or(|end| end > chunk.size)
        {
            return Err(INVALID_UPLOAD);
        }
        if chunk.offset == 0 {
            if Uuid::parse_str(&chunk.id).is_err()
                || self.saved.contains_key(&chunk.id)
                || self.saved.len() >= kraken::engine::ATTACHMENT_LIMIT
                || chunk.size > BATCH_BYTES.saturating_sub(self.total)
                || attachment::upload_size_limit(&chunk.name).is_none_or(|limit| chunk.size > limit)
            {
                return Err(INVALID_UPLOAD);
            }
            self.pending = Some(Pending {
                id: chunk.id.clone(),
                name: chunk.name.clone(),
                size: chunk.size,
                received: 0,
                file: temporary_file().map_err(|_| STORAGE_ERROR)?,
            });
        }
        let pending = self
            .pending
            .as_mut()
            .filter(|pending| {
                pending.id == chunk.id
                    && pending.name == chunk.name
                    && pending.size == chunk.size
                    && pending.received == chunk.offset
            })
            .ok_or(MISSING_UPLOAD)?;
        pending.file.write_all(&data).map_err(|_| STORAGE_ERROR)?;
        pending.received += data.len() as u64;
        Ok(self
            .pending
            .take_if(|pending| pending.received == pending.size))
    }
}

fn temporary_file() -> io::Result<File> {
    let path = env::temp_dir().join(format!("kraken-upload-{}", Uuid::new_v4()));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    // The descriptor owns the partial upload, including when the viewer disconnects.
    std::fs::remove_file(path)?;
    Ok(file)
}

pub(super) async fn paths(
    subscription: &Option<Subscription>,
    ids: Vec<String>,
) -> Result<Vec<PathBuf>, CommandError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    if ids.len() > kraken::engine::ATTACHMENT_LIMIT {
        return Err(INVALID_UPLOAD);
    }
    let uploads = subscription
        .as_ref()
        .ok_or(MISSING_UPLOAD)?
        .uploads
        .lock()
        .await;
    ids.iter()
        .map(|id| uploads.saved.get(id).cloned().ok_or(MISSING_UPLOAD))
        .collect()
}

impl WorkspaceChats {
    pub(super) async fn begin_phone_attachments(
        &self,
        chat_id: &str,
        subscription: &Option<Subscription>,
    ) -> Result<Reply, CommandError> {
        let room = self.subscribed_native(chat_id, subscription).await?;
        let identified = desktop_client::FRONTEND
            .try_with(|identity| identity.is_some())
            .unwrap_or(false);
        if !identified {
            return Err(FRONTEND_ID_REQUIRED);
        }
        let engine = {
            let state = room.room.state.lock().await;
            if state.chat.read_only {
                return Err(NATIVE_CHAT_READ_ONLY);
            }
            state.native_engine.clone().ok_or(NATIVE_CHAT_READ_ONLY)?
        };
        room.desktop
            .check_control(&engine, &room.target)
            .await
            .map_err(desktop_error)?;
        let uploads = &subscription.as_ref().ok_or(MISSING_UPLOAD)?.uploads;
        *uploads.lock().await = Uploads {
            engine,
            ..Uploads::default()
        };
        Ok(Reply::Accepted)
    }

    pub(super) async fn upload_phone_attachment(
        &self,
        chat_id: &str,
        chunk: Chunk,
        subscription: &Option<Subscription>,
    ) -> Result<Reply, CommandError> {
        let room = self.subscribed_native(chat_id, subscription).await?;
        let mut uploads = subscription
            .as_ref()
            .ok_or(MISSING_UPLOAD)?
            .uploads
            .lock()
            .await;
        if uploads.engine.is_empty() {
            return Err(MISSING_UPLOAD);
        }
        let Some(pending) = uploads.append(chunk)? else {
            return Ok(Reply::Accepted);
        };
        room.desktop
            .check_control(&uploads.engine, &room.target)
            .await
            .map_err(desktop_error)?;
        let workspace = room.target.workspace.clone();
        let linked = if room.desktop.is_linked() {
            Some((room.desktop.socket().await.map_err(desktop_error)?, uploads.engine.clone()))
        } else {
            None
        };
        let Pending {
            id,
            name,
            size,
            mut file,
            ..
        } = pending;
        let path = tokio::task::spawn_blocking(move || {
            file.rewind()?;
            match linked {
                Some((socket, engine)) => attachment::upload_reader(&socket, &workspace, &engine, &name, size, file, |_, _| Ok(())),
                None => attachment::store_uploaded(&workspace, &name, size, file),
            }
        })
        .await
        .map_err(|_| STORAGE_ERROR)?
        .map_err(|_| STORAGE_ERROR)?;
        uploads.saved.insert(id, path);
        uploads.total += size;
        Ok(Reply::Accepted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;

    #[test]
    fn attachment_chunks_reject_bad_offsets_paths_and_sizes() {
        let mut uploads = Uploads::default();
        let id = Uuid::new_v4().to_string();
        let chunk = |name: &str, size, offset, bytes: &[u8]| Chunk {
            id: id.clone(),
            name: name.into(),
            size,
            offset,
            data: STANDARD.encode(bytes),
        };
        assert!(uploads.append(chunk("../private.txt", 2, 0, b"a")).is_err());
        assert!(
            uploads
                .append(chunk("large.txt", BATCH_BYTES + 1, 0, b"a"))
                .is_err()
        );
        assert!(
            uploads
                .append(chunk("notes.txt", 5, 0, b"he"))
                .unwrap()
                .is_none()
        );
        assert!(uploads.append(chunk("notes.txt", 5, 3, b"lo")).is_err());
        let mut file = uploads
            .append(chunk("notes.txt", 5, 2, b"llo"))
            .unwrap()
            .unwrap()
            .file;
        file.rewind().unwrap();
        let mut text = String::new();
        file.read_to_string(&mut text).unwrap();
        assert_eq!(text, "hello");
    }
}
