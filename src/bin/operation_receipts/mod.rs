use super::*;

const WINDOW_SECONDS: u64 = 3600;
const RECEIPT_LIMIT: usize = 8192;
const UNKNOWN: CommandError = (
    ErrorCode::OutcomeUnknown,
    "The owner could not confirm this action. Check the chat before trying again.",
);

type Outcome = Result<Confirmation, CommandError>;

#[derive(Clone)]
enum Confirmation {
    Turn(String),
    Queue(String),
    Accepted,
}

struct ReceiptEntry {
    window: u64,
    command_hash: [u8; 32],
    confirmation: watch::Receiver<Option<Outcome>>,
}

pub(super) struct OperationReceipts {
    epoch: Uuid,
    started: Instant,
    entries: Mutex<HashMap<Uuid, ReceiptEntry>>,
}

impl Default for OperationReceipts {
    fn default() -> Self {
        Self {
            epoch: Uuid::new_v4(),
            started: Instant::now(),
            entries: Mutex::new(HashMap::new()),
        }
    }
}

impl OperationReceipts {
    fn current_window(&self) -> u64 {
        self.started.elapsed().as_secs() / WINDOW_SECONDS
    }

    pub(super) fn window(&self) -> String {
        format!("{}:{}", self.epoch, self.current_window())
    }

    pub(super) async fn execute(
        &self,
        app: &App,
        window: &str,
        operation_id: &str,
        command: Command,
        subscription: Option<&Subscription>,
        actor: Option<&Actor>,
        frontend: Option<&kraken::chat_control::Identity>,
    ) -> CommandResult {
        let chat_id = match &command {
            Command::Send { chat_id, .. }
            | Command::SubmitReviewedSkills { chat_id, .. }
            | Command::Stop { chat_id, .. }
            | Command::AnswerApproval { chat_id, .. }
            | Command::AnswerNativeInteraction { chat_id, .. } => chat_id,
            _ => {
                return Err((
                    ErrorCode::InvalidRequest,
                    "This action has no operation receipt",
                ));
            }
        };
        let subscription = subscription
            .filter(|value| &value.chat_id == chat_id)
            .ok_or((
                ErrorCode::Conflict,
                "Open the chat before sending or checking this action",
            ))?;
        let id = Uuid::parse_str(operation_id)
            .ok()
            .filter(|id| id.get_version_num() == 4 && id.to_string() == operation_id)
            .ok_or((ErrorCode::InvalidRequest, "Invalid operation ID"))?;
        let fingerprint = frontend.and_then(|identity| identity.key.id().ok());
        let command_hash = Sha256::digest(serde_json::to_vec(&(&command, fingerprint)).expect("serialize command"));

        let mut confirmation = {
            let mut entries = self.entries.lock().await;
            let current = self.current_window();
            let oldest = current.saturating_sub(1);
            let window = window
                .split_once(':')
                .filter(|(epoch, _)| Uuid::parse_str(epoch).ok() == Some(self.epoch))
                .and_then(|(_, index)| index.parse::<u64>().ok())
                .filter(|index| (oldest..=current).contains(index))
                .ok_or(UNKNOWN)?;
            entries.retain(|_, entry| entry.window >= oldest);
            if let Some(entry) = entries.get(&id) {
                if entry.command_hash.as_slice() != command_hash.as_slice()
                    || entry.window != window
                {
                    return Err((
                        ErrorCode::Conflict,
                        "The operation ID belongs to another action",
                    ));
                }
                entry.confirmation.clone()
            } else {
                if entries.len() >= RECEIPT_LIMIT {
                    return Err((
                        ErrorCode::Unavailable,
                        "The owner action queue is full. Try later.",
                    ));
                }
                let (sender, receiver) = watch::channel(None);
                entries.insert(
                    id,
                    ReceiptEntry {
                        window,
                        command_hash: command_hash.into(),
                        confirmation: receiver.clone(),
                    },
                );
                let app = app.clone();
                let actor = actor.cloned();
                let frontend = frontend.cloned();
                let mut subscription = Some(subscription.command_scope());
                // Accepted work outlives the socket that submitted it.
                tokio::spawn(async move {
                    let outcome = match app
                        .command(command, &id.to_string(), &mut subscription, actor.as_ref(), frontend.as_ref())
                        .await
                    {
                        Ok((Reply::TurnAccepted { turn_id }, _)) => Ok(Confirmation::Turn(turn_id)),
                        Ok((Reply::Queued { queue_id }, _)) => Ok(Confirmation::Queue(queue_id)),
                        Ok((Reply::Accepted, _)) => Ok(Confirmation::Accepted),
                        Err((ErrorCode::Unavailable | ErrorCode::Internal, _)) | Ok(_) => {
                            Err(UNKNOWN)
                        }
                        Err(error) => Err(error),
                    };
                    sender.send_replace(Some(outcome));
                });
                receiver
            }
        };

        let outcome = confirmation
            .wait_for(Option::is_some)
            .await
            .map_err(|_| UNKNOWN)?;
        let reply = match outcome.clone().expect("confirmed by the Mac")? {
            Confirmation::Turn(turn_id) => Reply::TurnAccepted { turn_id },
            Confirmation::Queue(queue_id) => Reply::Queued { queue_id },
            Confirmation::Accepted => Reply::Accepted,
        };
        Ok((reply, Vec::new()))
    }
}
