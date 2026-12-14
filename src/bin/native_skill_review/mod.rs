use super::desktop_client::{SkillDraft, SkillOperation};
use super::*;
use kraken::client_protocol::{NativeSkillAction, NativeSkillAnswer};

const REVIEW_LIFETIME: Duration = Duration::from_secs(90);
pub(super) const REVIEW_REQUIRED: CommandError = (
    ErrorCode::Conflict,
    "Review the skills for this draft before submitting it.",
);
pub(super) const REVIEW_EXPIRED: CommandError = (
    ErrorCode::Conflict,
    "The skill review expired or changed. Review the current draft again.",
);

pub(super) struct SkillSession {
    viewer: String,
    pending: Mutex<Option<PreparedSkills>>,
}

impl Default for SkillSession {
    fn default() -> Self {
        Self {
            viewer: Uuid::new_v4().to_string(),
            pending: Mutex::new(None),
        }
    }
}

impl SkillSession {
    pub(super) async fn cancel(&self, challenge: &str) {
        self.pending
            .lock()
            .await
            .take_if(|review| review.challenge == challenge);
    }
}

struct PreparedSkills {
    engine: String,
    challenge: String,
    token: String,
    draft: SkillDraft,
    action: NativeSkillAction,
    started: Instant,
}

pub(super) struct ReviewedSkills {
    prepared: PreparedSkills,
    viewer: String,
    answers: Vec<NativeSkillAnswer>,
}

impl ReviewedSkills {
    pub(super) fn verify(
        &self,
        engine: &str,
        target: &Target,
        operation: &SkillOperation,
    ) -> Result<(), CommandError> {
        if self.prepared.engine != engine
            || self.prepared.draft.workspace != target.workspace
            || self.prepared.draft.thread != target.thread
            || &self.prepared.draft.operation != operation
        {
            return Err(REVIEW_EXPIRED);
        }
        Ok(())
    }

    pub(super) async fn submit(
        &self,
        client: &DesktopClient,
        id: &str,
    ) -> Result<desktop_client::Receipt, DesktopFailure> {
        client
            .submit_reviewed_skills(
                &self.prepared.engine,
                &self.viewer,
                &self.prepared.token,
                id,
                &self.prepared.draft,
                &self.answers,
            )
            .await
    }
}

pub(super) fn explicit_skill_candidate(text: &str) -> bool {
    text.split('$').skip(1).any(|tail| {
        let name_bytes = tail
            .bytes()
            .take_while(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b':'))
            .take(101)
            .count();
        (1..=100).contains(&name_bytes)
    })
}

impl WorkspaceChats {
    pub(super) async fn review_phone_skills(
        &self,
        chat_id: &str,
        text: String,
        action: NativeSkillAction,
        attachments: Vec<PathBuf>,
        subscription: &Option<Subscription>,
    ) -> Result<Reply, CommandError> {
        let native = self.subscribed_native(chat_id, subscription).await?;
        let session = &subscription.as_ref().ok_or(REVIEW_EXPIRED)?.skills;
        session.pending.lock().await.take();
        if native.target.model_prefix != "openai/"
            || text.len() > MESSAGE_LIMIT
            || !explicit_skill_candidate(&text)
        {
            return Err((
                ErrorCode::InvalidRequest,
                "This Codex draft has no explicit skill to review.",
            ));
        }
        let (engine, operation) = match &action {
            NativeSkillAction::Send => {
                let (engine, model, name) = self.native_send_settings(&native).await?;
                if native
                    .room
                    .state
                    .lock()
                    .await
                    .turn
                    .as_ref()
                    .is_some_and(|turn| turn.status == TurnStatus::Running)
                {
                    return Err((ErrorCode::Conflict, "A turn is already running"));
                }
                (
                    engine,
                    SkillOperation::Send {
                        model: name,
                        effort: model.and_then(|model| model.effort),
                    },
                )
            }
            NativeSkillAction::Queue { turn_id } | NativeSkillAction::Steer { turn_id } => {
                let (engine, public_turn) = native_followup_scope(&native, Some(turn_id)).await?;
                let turn = wait_for_native_turn(&native.room.state, &engine, &public_turn).await?;
                let mode = if matches!(action, NativeSkillAction::Queue { .. }) {
                    FollowupMode::Queue
                } else {
                    FollowupMode::Steer
                };
                (engine, skill_operation_for_followup(mode, turn))
            }
        };
        let draft = SkillDraft {
            workspace: native.target.workspace.clone(),
            thread: native.target.thread.clone(),
            text,
            attachments,
            operation,
        };
        let review = native.desktop.review_skills(&engine, &session.viewer, &draft).await.map_err(|error| {
            match error {
                DesktopFailure::InvalidRequest | DesktopFailure::Unavailable | DesktopFailure::Transport => (
                    ErrorCode::Unavailable, "The Mac could not review this skill. Reconnect an owner build that supports skill reviews.",
                ),
                _ => desktop_error(error),
            }
        })?.ok_or(REVIEW_EXPIRED)?;
        let challenge = Uuid::new_v4().to_string();
        *session.pending.lock().await = Some(PreparedSkills {
            engine,
            challenge: challenge.clone(),
            token: review.token,
            draft,
            action,
            started: Instant::now(),
        });
        Ok(Reply::SkillReview {
            challenge,
            skills: review.skills,
        })
    }

    pub(super) async fn submit_phone_skills(
        &self,
        chat_id: &str,
        request_id: &str,
        challenge: &str,
        text: String,
        answers: Vec<NativeSkillAnswer>,
        attachments: &[PathBuf],
        subscription: &Option<Subscription>,
    ) -> Result<Reply, CommandError> {
        let native = self.subscribed_native(chat_id, subscription).await?;
        let session = &subscription.as_ref().ok_or(REVIEW_EXPIRED)?.skills;
        if answers.len() > 60 {
            return Err((ErrorCode::InvalidRequest, "Too many skill choices."));
        }
        let prepared = session
            .pending
            .lock()
            .await
            .take_if(|review| {
                review.challenge == challenge
                    && review.draft.text == text
                    && review.draft.attachments == attachments
                    && review.started.elapsed() < REVIEW_LIFETIME
            })
            .ok_or(REVIEW_EXPIRED)?;
        let action = prepared.action.clone();
        let approved = ReviewedSkills {
            prepared,
            viewer: session.viewer.clone(),
            answers,
        };
        match action {
            NativeSkillAction::Send => {
                self.submit_native(&native, request_id, text, attachments, Some(approved))
                    .await
            }
            NativeSkillAction::Queue { turn_id } => {
                self.followup_native(
                    &native,
                    request_id,
                    Some(&turn_id),
                    text,
                    attachments,
                    FollowupMode::Queue,
                    Some(approved),
                )
                .await
            }
            NativeSkillAction::Steer { turn_id } => {
                self.followup_native(
                    &native,
                    request_id,
                    Some(&turn_id),
                    text,
                    attachments,
                    FollowupMode::Steer,
                    Some(approved),
                )
                .await
            }
        }
    }
}

pub(super) fn skill_operation_for_followup(mode: FollowupMode, turn: String) -> SkillOperation {
    match mode {
        FollowupMode::Queue => SkillOperation::Queue { turn },
        FollowupMode::Steer => SkillOperation::Steer { turn },
    }
}

#[cfg(test)]
mod tests {
    use super::explicit_skill_candidate;

    #[test]
    fn phone_recognizes_the_owners_explicit_skill_prefixes() {
        assert!(explicit_skill_candidate(
            "Use [$archive-review](/fixture/SKILL.md)."
        ));
        assert!(explicit_skill_candidate("Use $plugin:skill."));
        assert!(!explicit_skill_candidate("Balance $ 4."));
        assert!(!explicit_skill_candidate(&format!("${}", "x".repeat(101))));
        assert!(explicit_skill_candidate(&format!("${}", "x".repeat(100))));
    }
}
