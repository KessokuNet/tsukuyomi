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
//! them ([`drop_url_media`]).
//!
//! A tool the endpoint does not expose degrades the same way, one step out: the Adaption Stack
//! answers a request carrying a tool its harness has never heard of with a 400 naming it
//! (`Harness requested unavailable tool "exa_search"`), and that one tool would fail every turn
//! on the profile — a background task dies on the tool it was offered and never gets to run.
//! The tool is withheld from every request this provider sends from then on, the model is told
//! it is gone, and the call is retried ([`Provider::withhold_unavailable`]): the refusal costs
//! the tool, not the turn. Every other provider failure still fails the call.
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
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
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
    /// The tools this endpoint refused as unavailable, by the name the run
    /// advertised: learned from the refusal that names one
    /// ([`Provider::refuse_unavailable`]) and withheld from every request
    /// from then on, so one unusable tool costs the tool rather than the turn.
    unavailable: Mutex<BTreeSet<String>>,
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
            unavailable: Mutex::new(BTreeSet::new()),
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
            let mut sending = request.clone();
            self.withhold_unavailable(&mut sending);
            match self.model.call(sending).await {
                Ok(response) => return Ok(reply(response)),
                Err(error) => {
                    if self.retry_without_dead_media(&mut request, &error) {
                        continue;
                    }
                    if past_the_window(&error) && drop_oldest(&mut request) {
                        tracing::warn!(
                            provider = %self.name,
                            left = request.chat_history.len(),
                            "the endpoint refused the request as too large; the oldest history is dropped and the call is retried"
                        );
                        continue;
                    }
                    let refused = self.refuse_unavailable(&request, &error);
                    if refused.is_empty() {
                        return Err(failed(error));
                    }
                    tracing::warn!(
                        provider = %self.name,
                        tools = %refused.join(", "),
                        "the endpoint does not expose tools the run offers; they are withheld from every request from now on and the model is told"
                    );
                    tell_unavailable(&mut request, &refused);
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
            let mut sending = request.clone();
            self.withhold_unavailable(&mut sending);
            let mut sent = false;
            match self.stream_once(sending, deltas, &mut sent).await {
                Ok(settled) => return Ok(settled),
                Err(error) => {
                    if sent {
                        return Err(failed(error));
                    }
                    if self.retry_without_dead_media(&mut request, &error) {
                        continue;
                    }
                    if past_the_window(&error) && drop_oldest(&mut request) {
                        tracing::warn!(
                            provider = %self.name,
                            left = request.chat_history.len(),
                            "the endpoint refused the request as too large; the oldest history is dropped and the call is retried"
                        );
                        continue;
                    }
                    let refused = self.refuse_unavailable(&request, &error);
                    if refused.is_empty() {
                        return Err(failed(error));
                    }
                    tracing::warn!(
                        provider = %self.name,
                        tools = %refused.join(", "),
                        "the endpoint does not expose tools the run offers; they are withheld from every request from now on and the model is told"
                    );
                    tell_unavailable(&mut request, &refused);
                }
            }
        }
    }
}

/// A provider's failure as the loop's.
fn failed(error: ProviderError) -> tsukuyomi_core::Error {
    tsukuyomi_core::Error::Model(error.to_string())
}

/// The tool names `error` reports as unavailable. Both the error's own text and the
/// preserved response body are read: the Adaption Stack answers a request carrying a
/// tool its harness does not expose with `Harness requested unavailable tool
/// "exa_search" (HTTP 400, invalid_request_error)`, and only the names after that
/// phrase are taken — a 400 about a tool's arguments also names the tool, and dropping
/// a working tool for it would trade a failed call for a silently crippled one.
fn unavailable_tools(error: &ProviderError) -> Vec<String> {
    let text = error.to_string();
    let body = error.provider_response_body().unwrap_or_default();
    let mut names = refused_names(&text);
    names.extend(refused_names(body));
    names.sort();
    names.dedup();
    names
}

/// The tool names after every `unavailable tool` in `text`: quoted names, separated by
/// commas and "and", as an error lists them, ending at the first run of text that is
/// not a name (` (HTTP 400` after them, or the sentence around them).
fn refused_names(text: &str) -> Vec<String> {
    const PHRASE: &str = "unavailable tool";
    let mut names = Vec::new();
    let mut rest = text;
    while let Some(found) = rest.find(PHRASE) {
        rest = &rest[found + PHRASE.len()..];
        let rest = rest.strip_prefix('s').unwrap_or(rest);
        // Names are quoted; a body that was re-embedded in a log line escapes the
        // quotes (`\"exa_search\"`), so both are trimmed off the name.
        let listing = rest.split(['(', '\n']).next().unwrap_or_default();
        let mut quoted = listing.split('"');
        quoted.next();
        while let Some(name) = quoted.next() {
            let name = name.trim_matches(|c: char| c == '\\' || c == ' ');
            if name.is_empty() || !name.chars().all(is_tool_name_char) {
                break;
            }
            names.push(name.to_string());
        }
    }
    names
}

/// Whether a tool advertised as `name` is the tool a provider calls `named`: the same
/// name, or one a tool server prefixed (`bocchi__exa__search` answers a refusal that
/// says `search`).
fn answers_to(name: &str, named: &str) -> bool {
    match name.strip_suffix(named) {
        Some(prefix) => {
            prefix.is_empty()
                || prefix.ends_with("__")
                || prefix.ends_with("::")
                || prefix.ends_with(':')
        }
        None => false,
    }
}

fn is_tool_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':' | '-')
}

/// Tell the model, as standing context, that the endpoint does not have `tools`: a tool
/// that quietly disappeared from the list invites a call, and the call then reads as the
/// model's mistake. First in the conversation, as rig's own `preamble` places a rule.
fn tell_unavailable(request: &mut CompletionRequest, tools: &[String]) {
    let note = format!(
        "The endpoint serving this conversation does not expose these tools, and they are \
         no longer offered: {}. Do not call them; continue with the tools that remain.",
        tools.join(", "),
    );
    request
        .chat_history
        .insert(0, Arc::new(RigMessage::system(note)));
}

/// Whether `error` is a provider refusing the request for length: a fallback member's
/// `context_length_exceeded`, the router's "request is too large for this model", or the
/// window phrased as exceeded. The wording differs per member of a routing group, so the
/// text is what is matched. A 400 that says nothing about length is left to the caller.
fn past_the_window(error: &ProviderError) -> bool {
    let text = error.to_string();
    let body = error.provider_response_body().unwrap_or_default();
    [text.as_str(), body].iter().any(|text| {
        let text = text.to_ascii_lowercase();
        text.contains("context_length_exceeded")
            || text.contains("too large for this model")
            || text.contains("reduce the length of the messages")
            || text.contains("maximum context length")
    })
}

/// Drop the oldest half of `request`'s history so the next attempt can fit, and say whether
/// anything went. The kept history is moved forward to a user turn: a tool result whose call
/// was dropped, or an answer with nothing before it, is a request the provider refuses for a
/// different reason, and spending the retry on that would only lose more of the conversation.
/// `false` when there is nothing left to drop, so the failure propagates instead of looping.
fn drop_oldest(request: &mut CompletionRequest) -> bool {
    let total = request.chat_history.len();
    if total <= 2 {
        return false;
    }
    let mut from = total / 2;
    while from < total && !opens_the_history(&request.chat_history[from]) {
        from += 1;
    }
    if from >= total {
        return false;
    }
    request.chat_history.drain(..from);
    true
}

/// Whether `message` can stand at the head of a request: a user turn carrying text, rather
/// than a tool result or an assistant answer that would answer nothing.
fn opens_the_history(message: &RigMessage) -> bool {
    match message {
        RigMessage::User { content } => content
            .iter()
            .any(|part| matches!(part, UserContent::Text(_))),
        _ => false,
    }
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

    /// `request` with the tools this endpoint refused left out, at the wire
    /// only: the run still believes it offered them, so a call the model makes
    /// anyway is answered by whoever owns the tool rather than refused here.
    fn withhold_unavailable(&self, request: &mut CompletionRequest) {
        let refused = self.unavailable.lock().unwrap_or_else(|error| error.into_inner());
        if refused.is_empty() {
            return;
        }
        request
            .tools
            .retain(|tool| !refused.contains(tool.name.as_str()));
    }

    /// The tools `error` names as unavailable, as this request advertises them,
    /// remembered for every later request from this provider: the names learned
    /// now, each learned once. Empty when the refusal names no tool the request
    /// carries — a hallucinated call, another harness's naming, a failure that
    /// has nothing to do with tools — and the call then fails as it always has.
    fn refuse_unavailable(
        &self,
        request: &CompletionRequest,
        error: &ProviderError,
    ) -> Vec<String> {
        let named = unavailable_tools(error);
        if named.is_empty() {
            return Vec::new();
        }
        let mut refused = self.unavailable.lock().unwrap_or_else(|error| error.into_inner());
        let mut learned = Vec::new();
        for tool in &request.tools {
            let name = tool.name.as_str();
            if named.iter().any(|named| answers_to(name, named)) && refused.insert(name.to_string())
            {
                learned.push(name.to_string());
            }
        }
        learned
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
            unavailable: Mutex::new(BTreeSet::new()),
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

    /// Regression for the Adaption Stack 400s of 2026-12-31 in
    /// `discord:#1472633405316268043` (kaguya@bocchi): every background task's turn carried the
    /// harness's `exa_search`, the stack answered `Harness requested unavailable tool
    /// "exa_search"`, and the turn — the task — died. The refusal names the tool, so the tool
    /// is learned, withheld from the next request, and the model is told; a 400 that names a
    /// tool for another reason, or names none, still fails the call.
    #[test]
    fn a_provider_refusing_a_tool_costs_the_tool_and_not_the_turn() {
        use rig_core::completion::ToolDefinition;
        use rig_core::message::ToolName;

        fn definition(name: &str) -> ToolDefinition {
            ToolDefinition::new(
                ToolName::new(name).expect("a name"),
                "does a thing",
                serde_json::json!({}),
            )
        }
        fn names(values: &[&str]) -> Vec<String> {
            values.iter().map(|value| value.to_string()).collect()
        }
        fn advertised(request: &CompletionRequest) -> Vec<String> {
            request
                .tools
                .iter()
                .map(|tool| tool.name.as_str().to_string())
                .collect()
        }

        let provider = Provider::new(
            &resolved(ApiType::OpenaiChat, Some("http://127.0.0.1:9/v1")),
            "t".into(),
        )
        .expect("a client");
        let body = r#"{"error":{"message":"Adaption Stack: Harness requested unavailable tool \"exa_search\" (HTTP 400, invalid_request_error)","type":"invalid_request_error","param":null,"code":null}}"#;
        let refusal = ProviderError::Response(body.to_string());
        assert_eq!(refused_names(body), names(&["exa_search"]));
        assert_eq!(unavailable_tools(&refusal), names(&["exa_search"]));

        let mut request = CompletionRequest::new("hi")
            .tools([definition("exa_search"), definition("bocchi__bash")]);
        assert_eq!(
            provider.refuse_unavailable(&request, &refusal),
            names(&["exa_search"])
        );
        provider.withhold_unavailable(&mut request);
        assert_eq!(advertised(&request), names(&["bocchi__bash"]));
        assert!(
            provider.refuse_unavailable(&request, &refusal).is_empty(),
            "a learned refusal is not learned twice, so the retry loop terminates"
        );

        // A tool server's prefix does not hide the tool the refusal names.
        let prefixed = CompletionRequest::new("hi").tools([definition("bocchi__exa__search")]);
        assert_eq!(
            provider.refuse_unavailable(
                &prefixed,
                &ProviderError::Response(
                    r#"Adaption Stack: Harness requested unavailable tool "search" (HTTP 400)"#
                        .to_string()
                )
            ),
            names(&["bocchi__exa__search"])
        );

        // A 400 about a tool's arguments names the tool and must not cost it.
        assert!(
            unavailable_tools(&ProviderError::Response(
                r#"{"error":{"message":"invalid arguments for tool exa_search"}}"#.to_string()
            ))
            .is_empty()
        );
        assert!(
            provider
                .refuse_unavailable(
                    &CompletionRequest::new("hi").tools([definition("bash")]),
                    &ProviderError::Response("provider exploded".to_string())
                )
                .is_empty()
        );
    }

    /// Regression for kaguya@bocchi on 2026-12-31: the conversation had grown past what the
    /// route serves, every turn was refused for length, and nothing could shrink it. A refusal
    /// that reads as length now costs the oldest history, and the turn carries on.
    #[test]
    fn a_provider_refusing_the_request_as_too_large_costs_the_oldest_history_and_not_the_turn() {
        let refusal = ProviderError::Response(
            r#"{"error":{"code":"context_length_exceeded","message":"opencode-go: Your request is too large for this model. Please reduce the length of the messages or attachments, or run compaction."}}"#
                .to_string(),
        );
        assert!(past_the_window(&refusal), "read as length");
        assert!(
            past_the_window(&ProviderError::Response(
                r#"{"error":{"message":"Adaption: The model provider rejected the request (HTTP 400, invalid_request)"}}"#.to_string()
            )) == false,
            "a 400 that says nothing about length is not guessed at"
        );
        assert!(
            !past_the_window(&ProviderError::Response(
                r#"Adaption Stack: Harness requested unavailable tool "exa_search" (HTTP 400)"#
                    .to_string()
            )),
            "a tool refusal is not read as length"
        );

        let mut request = CompletionRequest::new("hi");
        for index in 0..8 {
            request
                .chat_history
                .push(Arc::new(RigMessage::user(format!("turn {index}"))));
        }
        let total = request.chat_history.len();
        assert!(drop_oldest(&mut request), "the oldest half goes");
        assert!(request.chat_history.len() < total, "the rest stays");
        assert!(
            opens_the_history(&request.chat_history[0]),
            "what is left opens on a user turn"
        );

        // A cut never lands on a message that cannot open a request.
        let mut guarded = CompletionRequest::new("hi");
        guarded.chat_history.push(Arc::new(RigMessage::user("turn 1")));
        guarded.chat_history.push(Arc::new(RigMessage::system("a preamble")));
        guarded.chat_history.push(Arc::new(RigMessage::user("turn 2")));
        assert!(drop_oldest(&mut guarded));
        assert_eq!(guarded.chat_history.len(), 1, "the cut moved past the preamble");
        assert!(opens_the_history(&guarded.chat_history[0]));

        // Nothing left to drop: the failure propagates instead of looping.
        let mut short = CompletionRequest::new("hi");
        assert!(!drop_oldest(&mut short));
    }
}
