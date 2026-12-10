//! The model the configuration names, reached through rig's own provider clients.
//!
//! [`Model`] is a seam that carries a prepared request to a provider and brings back its
//! turn. rig already speaks the wires `[provider.<name>]` can name — OpenAI's Chat
//! Completions and Anthropic's Messages — with their quirks, retries and error reports, so this
//! module builds rig's client for the configured `api_type`, erases it to one
//! [`DynModel<Completion>`], and translates its [`CompletionResponse`] into a [`ModelReply`].
//! Nothing here builds a prompt or a tool list: the loop prepared the request already.
//!
//! The endpoint is the provider's `endpoint`, as rig's client takes a base URL (an OpenAI-shaped
//! one ends in `/v1`); without one, the vendor's own. The token comes from the place the
//! provider names ([`Config::provider_token`]) and goes into rig's `Secret`, which never prints
//! it.
//!
//! OpenAI's legacy `/completions` (`openai_completions`) is a wire rig does not speak, so a
//! profile that names it is refused with that reason rather than sent somewhere else.
//!
//! This is the complete-reply path. The streaming the `/v1` listener needs is the same model's
//! [`DynModel::stream`], and arrives with that listener.

use async_trait::async_trait;
use rig_core::DynModel;
use rig_core::completion::{CompletionRequest, CompletionResponse};
use rig_core::operation::Completion;
use rig_core::providers::anthropic::AnthropicConfig;
use rig_core::providers::openai::OpenAIConfig;
use stable_eyre::eyre::{Result, bail};
use tsukuyomi_core::{Model, ModelReply};

use crate::config::{ApiType, Resolved};

/// A model served by a provider rig has a client for.
pub struct Provider {
    model: DynModel<Completion>,
    /// `<profile>/<model>`, for log lines.
    name: String,
}

impl Provider {
    /// rig's client for `resolved`, holding `token`.
    ///
    /// Refuses the `api_type`s that are not a network wire rig speaks: `dummy` is the offline
    /// model's, and `openai_completions` has no client.
    pub fn new(resolved: &Resolved<'_>, token: String) -> Result<Self> {
        let model: DynModel<Completion> = match resolved.api_type {
            ApiType::OpenaiChat => {
                let mut config = OpenAIConfig::new(token);
                if let Some(endpoint) = resolved.endpoint {
                    config = config.with_base_url(endpoint);
                }
                config.client().chat(resolved.model).erase()
            }
            ApiType::AnthropicMessages => {
                let mut config = AnthropicConfig::new(token);
                if let Some(endpoint) = resolved.endpoint {
                    config = config.with_base_url(endpoint);
                }
                config.client().completion(resolved.model).erase()
            }
            ApiType::OpenaiCompletions => bail!(
                "profile `{}` asks for OpenAI's legacy `/completions`, which rig has no client \
                 for; an endpoint that serves `/chat/completions` is `api_type = \"openai_chat\"`",
                resolved.profile
            ),
            ApiType::Dummy => bail!(
                "profile `{}` names the dummy, which is the offline model, not a provider",
                resolved.profile
            ),
        };
        Ok(Self {
            model,
            name: format!("{}/{}", resolved.profile, resolved.model),
        })
    }

    /// `<profile>/<model>`.
    pub fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait]
impl Model for Provider {
    async fn complete(&self, request: CompletionRequest) -> tsukuyomi_core::Result<ModelReply> {
        let response = self
            .model
            .call(request)
            .await
            .map_err(|error| tsukuyomi_core::Error::Model(error.to_string()))?;
        Ok(reply(response))
    }
}

/// rig's response as the loop's reply: its head (origin and stop), what it said and called,
/// what it cost, and the provider's own document.
fn reply(response: CompletionResponse) -> ModelReply {
    ModelReply {
        head: response.head(),
        content: response.choice,
        usage: response.usage,
        raw: response.raw,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resolved(api_type: ApiType, endpoint: Option<&'static str>) -> Resolved<'static> {
        Resolved {
            profile: "main",
            provider: "upstream",
            api_type,
            endpoint,
            model: "some-model",
            context_window: None,
        }
    }

    #[test]
    fn each_network_wire_gets_rigs_client_and_the_rest_are_refused_with_why() {
        let chat = Provider::new(
            &resolved(ApiType::OpenaiChat, Some("http://127.0.0.1:9/v1")),
            "t".into(),
        )
        .expect("chat completions is rig's");
        assert_eq!(chat.name(), "main/some-model");
        Provider::new(&resolved(ApiType::AnthropicMessages, None), "t".into())
            .expect("messages is rig's");

        let legacy = Provider::new(&resolved(ApiType::OpenaiCompletions, None), "t".into())
            .err()
            .expect("no client for /completions")
            .to_string();
        assert!(legacy.contains("openai_chat"), "{legacy}");
        assert!(Provider::new(&resolved(ApiType::Dummy, None), "t".into()).is_err());
    }

    #[tokio::test]
    async fn an_endpoint_that_cannot_be_reached_is_a_model_failure_not_a_panic() {
        // Port 9 (discard) on loopback: nothing answers, and nothing leaves the machine.
        let provider = Provider::new(
            &resolved(ApiType::OpenaiChat, Some("http://127.0.0.1:9/v1")),
            "t".into(),
        )
        .expect("a client");
        let failed = provider
            .complete(CompletionRequest::new("hi"))
            .await
            .expect_err("nothing listens");
        assert!(
            matches!(failed, tsukuyomi_core::Error::Model(_)),
            "{failed}"
        );
    }
}
