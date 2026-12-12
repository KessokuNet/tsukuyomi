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
//! Both paths are rig's: [`Model::complete`] is [`DynModel::call`], and [`Model::stream`] is
//! [`DynModel::stream`] — the same wire with the provider's own streaming, whose fragments are
//! handed on as they are read and whose fold ([`Streamed::finish`](rig_core::streaming::Streamed::finish))
//! is the reply, exactly what the complete call would have returned.

use async_trait::async_trait;
use futures::StreamExt;
use rig_core::DynModel;
use rig_core::completion::{AssistantContent, CompletionRequest, CompletionResponse};
use rig_core::error::ProviderError;
use rig_core::operation::Completion;
use rig_core::providers::anthropic::AnthropicConfig;
use rig_core::providers::openai::OpenAIConfig;
use rig_core::streaming::{Item, PartKind, StreamEvent};
use stable_eyre::eyre::{Result, bail};
use tsukuyomi_core::{Delta, Model, ModelReply, Sink};

use crate::config::{ApiType, Resolved};
#[cfg(test)]
use crate::config::ProfileKind;
use rig_core::completion::Reasoning;

/// A model served by a provider rig has a client for.
pub struct Provider {
    model: DynModel<Completion>,
    /// `<profile>/<model>`, for log lines.
    name: String,
    /// The profile's reasoning effort, set on every request that does not carry its own.
    reasoning: Option<Reasoning>,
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
            ApiType::TypesafeSystemOne | ApiType::OpenaiDecisions => bail!(
                "profile `{}` names a classifier, which answers a judge's questions and cannot \
                 hold a conversation; name it as `[judge] model`",
                resolved.profile
            ),
        };
        Ok(Self {
            model,
            name: format!("{}/{}", resolved.profile, resolved.model),
            reasoning: resolved.reasoning_effort.map(|effort| effort.reasoning()),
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
            .call(self.options(request))
            .await
            .map_err(failed)?;
        Ok(reply(response))
    }

    /// rig's stream of the same call: each fragment is handed on as it is read, and rig's own
    /// fold of the stream — the response a complete call would have returned — is the reply.
    async fn stream(
        &self,
        request: CompletionRequest,
        deltas: Sink<'_>,
    ) -> tsukuyomi_core::Result<ModelReply> {
        let mut stream = self.model.stream(self.options(request)).map_err(failed)?;
        while let Some(item) = stream.next().await {
            if let Some(delta) = delta(item.map_err(failed)?) {
                deltas(delta);
            }
        }
        Ok(reply(stream.finish().await.map_err(failed)?))
    }
}

/// A provider's failure as the loop's.
fn failed(error: ProviderError) -> tsukuyomi_core::Error {
    tsukuyomi_core::Error::Model(error.to_string())
}

/// One item of rig's stream as a fragment, when it is one: text, reasoning, a call opening,
/// its arguments growing, or its end. A part's start is only news for a call (its name); a
/// payload rig did not model is the provider's business, not the turn's.
fn delta(item: Item<StreamEvent>) -> Option<Delta> {
    let Item::Event(event) = item else {
        return None;
    };
    Some(match event {
        StreamEvent::Text { text, .. } => Delta::Text(text),
        StreamEvent::Reasoning { text, .. } => Delta::Reasoning(text),
        StreamEvent::Start {
            part,
            kind: PartKind::ToolCall,
            name,
        } => Delta::ToolCall {
            part: part.index(),
            name: name.map(|name| name.to_string()).unwrap_or_default(),
        },
        StreamEvent::Arguments { part, json } => Delta::Arguments {
            part: part.index(),
            json,
        },
        StreamEvent::End {
            part,
            content: AssistantContent::ToolCall(call),
        } => Delta::ToolCalled {
            part: part.index(),
            id: call.id.to_string(),
            name: call.function.name.to_string(),
            arguments: call.function.raw_arguments(),
        },
        _ => return None,
    })
}

impl Provider {
    /// `request` with the profile's options where it says nothing of its own.
    fn options(&self, mut request: CompletionRequest) -> CompletionRequest {
        if request.options.reasoning.is_none() {
            request.options.reasoning = self.reasoning;
        }
        request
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
            kind: ProfileKind::implied_by(api_type),
            api_type,
            endpoint,
            model: "some-model",
            context_window: None,
            reasoning_effort: None,
            structured_output: false,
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

    /// rig's scripted model behind the same erasure a real client goes through: what a stream
    /// hands on, and what it settles, without a network.
    #[tokio::test]
    async fn a_stream_hands_on_each_fragment_and_settles_rigs_own_fold() {
        use rig_core::test_utils::{MockCompletionModel, MockStreamEvent};
        use std::sync::Mutex;

        let scripted = MockCompletionModel::from_stream_turns([vec![
            MockStreamEvent::reasoning("thinking"),
            MockStreamEvent::text("hel"),
            MockStreamEvent::text("lo"),
            MockStreamEvent::tool_call("call_1", "lookup", serde_json::json!({ "q": 1 })),
            MockStreamEvent::final_response(rig_core::completion::Usage::default()),
        ]]);
        let provider = Provider {
            model: scripted.erase(),
            name: "mock/mock".to_string(),
            reasoning: None,
        };
        let seen = Mutex::new(Vec::new());
        let sink = |delta: Delta| seen.lock().expect("not poisoned").push(delta);
        let reply = provider
            .stream(CompletionRequest::new("hi"), &sink)
            .await
            .expect("the scripted stream ends");
        let seen = seen.into_inner().expect("not poisoned");

        let text: String = seen
            .iter()
            .filter_map(|delta| match delta {
                Delta::Text(text) => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "hello");
        assert_eq!(text, AssistantContent::concat_text(&reply.content));
        assert!(
            seen.iter()
                .any(|delta| matches!(delta, Delta::Reasoning(text) if text == "thinking")),
            "{seen:?}"
        );
        assert!(
            seen.iter().any(|delta| matches!(
                delta,
                Delta::ToolCalled { id, name, .. } if id == "call_1" && name == "lookup"
            )),
            "the finished call is identifiable beside its fragments: {seen:?}"
        );
        assert!(
            reply
                .content
                .iter()
                .any(|part| matches!(part, AssistantContent::ToolCall(_))),
            "the settled reply holds the call"
        );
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

    #[test]
    fn the_profiles_reasoning_fills_a_request_that_says_nothing_and_yields_to_one_that_does() {
        let mut resolved = resolved(ApiType::OpenaiChat, Some("http://127.0.0.1:1/v1"));
        resolved.reasoning_effort = Some(crate::config::ReasoningEffort::High);
        let provider = Provider::new(&resolved, "t".into()).expect("a client");
        let filled = provider.options(CompletionRequest::new("hi"));
        assert_eq!(
            filled.options.reasoning,
            Some(rig_core::completion::Effort::High.into())
        );
        let mut own = CompletionRequest::new("hi");
        own.options.reasoning = Some(Reasoning::Off);
        assert_eq!(
            provider.options(own).options.reasoning,
            Some(Reasoning::Off)
        );
    }
}
