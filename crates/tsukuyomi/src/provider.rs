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
//! A provider that cannot fetch a media URL at an image part is ignored rather than fatal: a
//! URL-sourced image whose origin is gone (a dead or expired CDN link in the replayed history)
//! would otherwise refuse every later call the same way and wedge the conversation forever, so
//! those parts degrade to a text placeholder naming the URL and the request is retried without
//! them ([`drop_url_media`]). Every other provider failure still fails the call.
//!
//! Both paths are rig's: [`Model::complete`] is [`DynModel::call`], and [`Model::stream`] is
//! [`DynModel::stream`] — the same wire with the provider's own streaming, whose fragments are
//! handed on as they are read and whose fold ([`Streamed::finish`](rig_core::streaming::Streamed::finish))
//! is the reply, exactly what the complete call would have returned.

use async_trait::async_trait;
use futures::StreamExt;
use rig_core::DynModel;
use rig_core::completion::message::{DocumentSourceKind, Message as RigMessage, UserContent};
use rig_core::completion::{AssistantContent, CompletionRequest, CompletionResponse};
use rig_core::error::ProviderError;
use rig_core::operation::Completion;
use rig_core::providers::anthropic::AnthropicConfig;
use rig_core::providers::openai::OpenAIConfig;
use rig_core::streaming::{Item, PartKind, StreamEvent};
use stable_eyre::eyre::{Result, bail};
use std::sync::Arc;
use tsukuyomi_core::{Delta, Model, ModelReply, Sink};

#[cfg(test)]
use crate::config::ProfileKind;
use crate::config::{ApiType, Resolved};
use crate::media::MediaCache;
use rig_core::completion::Reasoning;

/// A model served by a provider rig has a client for.
pub struct Provider {
    model: DynModel<Completion>,
    /// `<profile>/<model>`, for log lines.
    name: String,
    /// The profile's reasoning effort, set on every request that does not carry its own.
    reasoning: Option<Reasoning>,
    /// URL images fetched and sent inline, for an endpoint that takes only
    /// data URLs (`inline_images`); `None` leaves them as they came.
    media: Option<MediaCache>,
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
            media: resolved.inline_images.then(MediaCache::http),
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
        let mut request = self.options(request);
        self.prepare(&mut request).await;
        loop {
            match self.model.call(request.clone()).await {
                Ok(response) => return Ok(reply(response)),
                Err(error) => {
                    if !self.retry_without_dead_media(&mut request, &error) {
                        return Err(failed(error));
                    }
                }
            }
        }
    }

    /// rig's stream of the same call: each fragment is handed on as it is read, and rig's own
    /// fold of the stream — the response a complete call would have returned — is the reply.
    ///
    /// A refusal of a media URL is retried without those parts only before any fragment was
    /// handed on; after one, restarting would show the watcher a second beginning, so the
    /// failure propagates instead.
    async fn stream(
        &self,
        request: CompletionRequest,
        deltas: Sink<'_>,
    ) -> tsukuyomi_core::Result<ModelReply> {
        let mut request = self.options(request);
        self.prepare(&mut request).await;
        loop {
            let mut sent = false;
            match self.stream_once(request.clone(), deltas, &mut sent).await {
                Ok(settled) => return Ok(settled),
                Err(error) => {
                    if sent || !self.retry_without_dead_media(&mut request, &error) {
                        return Err(failed(error));
                    }
                }
            }
        }
    }
}

/// A provider's failure as the loop's.
fn failed(error: ProviderError) -> tsukuyomi_core::Error {
    tsukuyomi_core::Error::Model(error.to_string())
}

/// Whether `error` is a provider reporting that it cannot take a media URL at an image
/// part: Eri's `media_url_origin_error` (the code opencode-go-eri answers with when its
/// media proxy cannot download a part), any provider phrasing it as a failed media
/// download, or one refusing a plain URL where it takes only a base64 data URL (SubQ's
/// `Invalid input_image: "image_url" must be a base64 PNG, JPEG, or WebP data URL.`).
/// Both the error's own text and the preserved response body are read; these strings
/// appear only in that refusal, so matching them cannot misfire on an unrelated failure.
fn unusable_media_url(error: &ProviderError) -> bool {
    let text = error.to_string();
    let body = error.provider_response_body().unwrap_or_default();
    [text.as_str(), body].iter().any(|text| {
        text.contains("media_url_origin_error")
            || text.contains("failed to download media")
            || (text.contains("input_image") && text.contains("must be a base64"))
    })
}

/// `request` with every URL-sourced image part in its history replaced by a text placeholder
/// naming the URL, and how many were replaced. Inline (base64 or raw) images keep their place
/// — only a part the provider fetches itself can be dead at the origin — and text, tool results
/// and assistant messages are untouched. The placeholder keeps the shape compaction already
/// uses for an image it will not carry (`[image: …]`).
fn drop_url_media(request: &mut CompletionRequest) -> usize {
    let mut dropped = 0;
    for message in &mut request.chat_history {
        if let RigMessage::User { content } = Arc::make_mut(message) {
            for part in content {
                let UserContent::Image(image) = part else {
                    continue;
                };
                let DocumentSourceKind::Url(url) = &image.data else {
                    continue;
                };
                let unavailable = format!("[image: {url} (unavailable)]");
                *part = UserContent::text(unavailable);
                dropped += 1;
            }
        }
    }
    dropped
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

    /// `request` made ready for this endpoint's image handling: with inline
    /// images configured, every URL image is fetched (or read from the cache)
    /// and sent as base64, so the provider never fetches one itself.
    async fn prepare(&self, request: &mut CompletionRequest) {
        if let Some(media) = &self.media {
            media.inline(request).await;
        }
    }

    /// `request` stripped of its URL-sourced image parts and ready to retry, when `error` is a
    /// provider refusing a media URL and a part was dropped. Anything else
    /// — another failure, or the same refusal again with nothing left to drop — is `false`, and
    /// the caller fails the call as it always has. Stripping is all-at-once, so this succeeds
    /// at most once per request and the retry loop terminates.
    ///
    /// The dropped URLs are never logged: they are signed CDN links.
    fn retry_without_dead_media(
        &self,
        request: &mut CompletionRequest,
        error: &ProviderError,
    ) -> bool {
        if !unusable_media_url(error) {
            return false;
        }
        let dropped = drop_url_media(request);
        if dropped == 0 {
            return false;
        }
        tracing::warn!(
            provider = %self.name,
            dropped,
            "the provider could not fetch a media URL; its image parts became text and the request is retried"
        );
        true
    }

    /// One streaming attempt: rig's stream of `request`, each fragment handed to `deltas` as
    /// it is read, settling as rig's own fold. `sent` records whether a fragment went out, so
    /// the caller knows whether a refusal may still be retried from the beginning. The error
    /// stays rig's, untranslated, for the caller to judge.
    async fn stream_once(
        &self,
        request: CompletionRequest,
        deltas: Sink<'_>,
        sent: &mut bool,
    ) -> std::result::Result<ModelReply, ProviderError> {
        let mut stream = self.model.stream(request)?;
        while let Some(item) = stream.next().await {
            if let Some(fragment) = delta(item?) {
                *sent = true;
                deltas(fragment);
            }
        }
        Ok(reply(stream.finish().await?))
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
            inline_images: false,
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
        assert!(
            chat.media.is_none(),
            "URL images ride unless the endpoint asks for inline ones"
        );
        let mut inlining = resolved(ApiType::OpenaiChat, Some("http://127.0.0.1:9/v1"));
        inlining.inline_images = true;
        assert!(
            Provider::new(&inlining, "t".into())
                .expect("a client")
                .media
                .is_some(),
            "inline_images reaches the provider"
        );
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
            media: None,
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

    /// Regression for the 2026-12-16 wedge in `discord:#1472557069511950390` (kaguya@bocchi):
    /// a dead Discord CDN URL persisted in the replayed history made opencode-go-eri refuse
    /// every call with `media_url_origin_error`, failing the turn identically forever. The
    /// refusal is recognized by Eri's code and by the failed-download phrasing; an unrelated
    /// failure is not either. SubQ's refusal of a plain URL where it takes only data URLs
    /// (`Invalid input_image: "image_url" must be a base64 PNG, JPEG, or WebP data URL.`)
    /// is the same class and drops the part too.
    #[test]
    fn a_provider_that_cannot_take_a_media_url_is_recognized() {
        let refused = ProviderError::Response(
            r#"{"model":"muse-ember-1.1-free","error":{"code":"media_url_origin_error","message":"opencode-go-eri: failed to download media at input[88].content[1]: origin returned HTTP 404 (HTTP 400, media_url_origin_error)","param":null,"type":"invalid_request_error"}}"#
                .to_string(),
        );
        assert!(unusable_media_url(&refused), "{refused}");
        assert!(unusable_media_url(&ProviderError::Response(
            "failed to download media at input[2].content[0]".to_string()
        )));
        assert!(unusable_media_url(&ProviderError::Response(
            r#"Invalid input_image: "image_url" must be a base64 PNG, JPEG, or WebP data URL."#
                .to_string()
        )));
        assert!(!unusable_media_url(&ProviderError::Response(
            "provider exploded".to_string()
        )));
    }

    /// The same wedge, at the strip: the dead URL image in an earlier message becomes a text
    /// placeholder naming the URL, so the retry carries no part the provider must fetch; an
    /// inline image in the prompt is untouched; and a second pass finds nothing left to drop
    /// — which is what makes the retry loop terminate.
    #[test]
    fn a_url_image_becomes_a_text_placeholder_and_an_inline_one_is_untouched() {
        use rig_core::completion::message::{Image, ImageMediaType};

        let mut request = CompletionRequest::new(RigMessage::User {
            content: vec![
                UserContent::text("what is this?"),
                UserContent::Image(Image {
                    data: DocumentSourceKind::base64("aGk="),
                    media_type: Some(ImageMediaType::JPEG),
                    detail: None,
                    native: None,
                }),
            ],
        })
        .messages([RigMessage::User {
            content: vec![
                UserContent::text("look"),
                UserContent::Image(Image {
                    data: DocumentSourceKind::url("https://example.invalid/x.png"),
                    media_type: Some(ImageMediaType::PNG),
                    detail: None,
                    native: None,
                }),
            ],
        }]);

        assert_eq!(drop_url_media(&mut request), 1);
        assert_eq!(
            drop_url_media(&mut request),
            0,
            "a stripped request stays stripped"
        );

        let mut placeholder = false;
        let mut inline = false;
        for message in &request.chat_history {
            let RigMessage::User { content } = message.as_ref() else {
                continue;
            };
            for part in content {
                match part {
                    UserContent::Image(image) => {
                        assert_eq!(image.data, DocumentSourceKind::base64("aGk="));
                        inline = true;
                    }
                    UserContent::Text(text) => {
                        placeholder |=
                            text.text == "[image: https://example.invalid/x.png (unavailable)]";
                    }
                    _ => {}
                }
            }
        }
        assert!(placeholder, "the dead URL is named in text, not fetched");
        assert!(inline, "the inline image rides as it was");
    }
}
