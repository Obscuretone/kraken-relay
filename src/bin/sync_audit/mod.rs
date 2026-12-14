use kraken::client_protocol::{Approval, ApprovalDecision, BoundNativeInteraction, NativeDecision, NativeInteraction};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::net::IpAddr;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;

#[derive(Clone)]
pub(super) struct Actor {
    pub subject: String,
    pub client: Uuid,
    pub ip: IpAddr,
    pub user_agent: Option<String>,
}

pub(super) struct AuditLog {
    file: File,
    write_failed: bool,
}

#[derive(Serialize)]
struct Decision<'a> {
    version: u32,
    event: &'static str,
    at_unix_ms: u128,
    subject: &'a str,
    client_id: String,
    ip: IpAddr,
    user_agent: Option<&'a str>,
    chat_id: &'a str,
    turn_id: &'a str,
    approval_id: &'a str,
    command: Option<&'a str>,
    approval_sha256: String,
    decision: ApprovalDecision,
}

impl AuditLog {
    #[cfg(test)]
    pub(super) fn unwritable(file: File) -> Self {
        Self { file, write_failed: false }
    }

    pub fn open(path: &Path) -> io::Result<Self> {
        if !path.is_absolute() {
            return Err(io::Error::other("Approval audit path must be absolute"));
        }
        let file = OpenOptions::new()
            .append(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.nlink() != 1 || metadata.mode() & 0o057 != 0 {
            return Err(io::Error::other(
                "Approval audit requires a protected regular file",
            ));
        }
        // A single process writes the ledger. The kernel releases the lock
        // when this file descriptor closes, including after a crash.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            file,
            write_failed: false,
        })
    }

    pub fn record(
        &mut self,
        actor: &Actor,
        chat_id: &str,
        approval: &Approval,
        decision: ApprovalDecision,
    ) -> io::Result<()> {
        let hash = Sha256::digest(serde_json::to_vec(approval)?);
        self.append(&Decision {
            version: 1,
            event: "approval_decision",
            at_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(io::Error::other)?
                .as_millis(),
            subject: &actor.subject,
            client_id: actor.client.to_string(),
            ip: actor.ip,
            user_agent: actor.user_agent.as_deref(),
            chat_id,
            turn_id: &approval.turn_id,
            approval_id: &approval.approval_id,
            command: approval.command.as_deref(),
            approval_sha256: format!("{hash:x}"),
            decision,
        })
    }

    pub fn record_native(
        &mut self,
        actor: &Actor,
        chat_id: &str,
        engine: &str,
        interaction: &BoundNativeInteraction,
        decision: &NativeDecision,
    ) -> io::Result<()> {
        let hash = Sha256::digest(serde_json::to_vec(interaction)?);
        let command = match &interaction.prompt {
            NativeInteraction::Command { command, .. } => command.as_deref(),
            _ => None,
        };
        // Keep user answers and MCP form contents out of the audit file.
        let decision = match decision {
            NativeDecision::Command { accepted: true } => "allow_once",
            NativeDecision::Command { accepted: false } => "deny",
            NativeDecision::CommandForSession => "allow_for_session",
            NativeDecision::Questions { .. } => "answer_questions",
            NativeDecision::McpElicitation { .. } => "answer_mcp",
            NativeDecision::Permissions { filesystem: false, network: false, .. } => "deny_permissions",
            NativeDecision::Permissions { .. } => "grant_permissions",
            NativeDecision::ProjectChat { .. } => "decide_project_chat",
        };
        self.append(&serde_json::json!({
            "version": 1,
            "event": "native_approval_submitted",
            "at_unix_ms": SystemTime::now().duration_since(UNIX_EPOCH).map_err(io::Error::other)?.as_millis(),
            "subject": actor.subject,
            "client_id": actor.client.to_string(),
            "ip": actor.ip,
            "user_agent": actor.user_agent,
            "chat_id": chat_id,
            "owner_generation": engine,
            "interaction_id": interaction.interaction_id,
            "command": command,
            "approval_sha256": format!("{hash:x}"),
            "decision": decision,
        }))
    }

    fn append(&mut self, record: &impl Serialize) -> io::Result<()> {
        if self.write_failed {
            return Err(io::Error::other("Approval audit is unavailable"));
        }
        let mut line = serde_json::to_vec(record)?;
        line.push(b'\n');
        let result = self
            .file
            .write_all(&line)
            .and_then(|()| self.file.sync_data());
        self.write_failed = result.is_err();
        result
    }
}
