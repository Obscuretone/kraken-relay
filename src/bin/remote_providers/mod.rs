use super::remote_chat::TextChat;
use super::remote_codex::CodexText;
use kraken::client_protocol::{ModelChoice, ModelSelection};
use std::io;
use std::path::PathBuf;

const DEFAULT_MODEL: &str = "anthropic/default";

pub(super) struct RemoteProviders {
    claude: Option<TextChat>,
    codex: Option<CodexText>,
    models: Vec<ModelChoice>,
}

impl RemoteProviders {
    pub(super) async fn start(claude_cli: Option<PathBuf>, codex_cli: Option<PathBuf>) -> Self {
        let start_claude = async {
            let Some(binary) = claude_cli else {
                return (None, Vec::new());
            };
            let provider = match TextChat::start(binary).await {
                Ok(provider) => provider,
                Err(error) => {
                    eprintln!("Anthropic preview worker unavailable: {}", error.kind());
                    return (None, Vec::new());
                }
            };
            let mut models = provider.models().await.unwrap_or_default();
            if !models.iter().any(|choice| choice.model_id == DEFAULT_MODEL) {
                models.insert(
                    0,
                    ModelChoice {
                        model_id: DEFAULT_MODEL.into(),
                        label: "Claude default".into(),
                        provider_label: "Anthropic".into(),
                        efforts: Vec::new(),
                    },
                );
            }
            (Some(provider), models)
        };
        let start_codex = async {
            let binary = codex_cli?;
            match CodexText::start(binary).await {
                Ok(provider) => Some(provider),
                Err(error) => {
                    eprintln!("OpenAI preview worker unavailable: {}", error.kind());
                    None
                }
            }
        };

        let ((claude, mut models), codex) = tokio::join!(start_claude, start_codex);
        if let Some(provider) = &codex {
            models.extend(provider.models());
        }
        Self {
            claude,
            codex,
            models,
        }
    }

    pub(super) fn models(&self) -> &[ModelChoice] {
        &self.models
    }

    pub(super) fn default_selection(&self) -> Option<ModelSelection> {
        self.models
            .iter()
            .find(|choice| choice.model_id == DEFAULT_MODEL)
            .or_else(|| self.models.first())
            .map(|choice| ModelSelection {
                model_id: choice.model_id.clone(),
                effort: None,
            })
    }

    pub(super) fn accepts(&self, selection: &ModelSelection) -> bool {
        self.models.iter().any(|model| {
            model.model_id == selection.model_id
                && selection
                    .effort
                    .as_ref()
                    .is_none_or(|effort| model.efforts.contains(effort))
        })
    }

    pub(super) async fn respond(
        &self,
        prompt: String,
        selection: &ModelSelection,
    ) -> io::Result<String> {
        if !self.accepts(selection) {
            return Err(io::Error::other(
                "The selected model or effort is unavailable",
            ));
        }
        let effort = selection.effort.as_deref();
        if let (Some(provider), Some(model)) =
            (&self.claude, selection.model_id.strip_prefix("anthropic/"))
        {
            provider
                .respond(prompt, (model != "default").then_some(model), effort)
                .await
        } else if let (Some(provider), Some(model)) =
            (&self.codex, selection.model_id.strip_prefix("openai/"))
        {
            provider.respond(prompt, model, effort).await
        } else {
            Err(io::Error::other("The selected provider is unavailable"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn preview_login_failure_does_not_block_native_startup() {
        let absent = PathBuf::from("/missing-fixture-preview-cli");
        let providers = RemoteProviders::start(Some(absent.clone()), Some(absent)).await;
        assert!(providers.default_selection().is_none());
        assert!(providers.models().is_empty());
        assert!(!providers.accepts(&ModelSelection {
            model_id: DEFAULT_MODEL.into(),
            effort: None,
        }));
    }
}
