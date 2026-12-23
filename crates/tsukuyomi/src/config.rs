//! Non-secret configuration: `tsukuyomi.toml`, and the order it loses in.
//!
//! Three layers, one order: **a real environment variable wins, then the file, then the
//! built-in default.** The file is committed, so nothing in the file may be a secret — a
//! credential in a file this repository tracks would be a credential handed to everyone who
//! reads it. A secret is *named* here instead: a provider's token says which variable or
//! which file holds it, and [`Config::provider_token`] is the one place that reads it.
//!
//! The defaults are the schema's home (`tsukuyomi`/`kaguya`), not the store crate's own
//! (`kaguya`/`kaguya`, the pair the legacy store still runs on): a bot that inherits the wrong
//! default writes into another application's tables, which is the accident `migrate`
//! refuses by name.
//!
//! Why a file at all: the namespace is the project's name, and a name is not a secret. Held
//! in `.env` it is one — an environment value gets redacted, and then the word disappears
//! from every log line and path that contains it. Configuration lives here; only the
//! credential stays in the environment.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use stable_eyre::eyre::{Context, Result, bail, eyre};
use tsukuyomi_store::{Auth, DEFAULT_URL, SurrealConfig};

use crate::prompt::{Prompt, shipped, shipped_root, skill_dir_scopes, user_scopes};

/// The file, when `TSUKUYOMI_CONFIG` does not name another.
pub const FILE: &str = "tsukuyomi.toml";

/// The schema's home: the default namespace and database, here and in `migrate`.
pub const DEFAULT_NAMESPACE: &str = "tsukuyomi";
/// The database inside that namespace.
pub const DEFAULT_DATABASE: &str = "kaguya";
/// The bus, when nothing says otherwise.
pub const DEFAULT_BUS: &str = "nats://127.0.0.1:4222";
/// The profile used when `[agent].profile` does not name one.
pub const DEFAULT_PROFILE: &str = "main";

/// Everything that is not a secret.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(default)]
    store: Store,
    #[serde(default)]
    bus: Bus,
    #[serde(default)]
    agent: Agent,
    /// One entry per model endpoint, by name: `[provider.bifrost]`.
    #[serde(default)]
    provider: BTreeMap<String, Provider>,
    /// One entry per way of using them: `[profiles.coder]`.
    #[serde(default)]
    profiles: BTreeMap<String, Profile>,
    /// The HTTP wire: where other agents reach this one.
    #[serde(default)]
    a2a: A2a,
    /// The webhook wake endpoint: where outside callers ask for a wake. The section being
    /// there is what turns it on; it has no listen of its own and shares the `[a2a]` one.
    webhook: Option<Webhook>,
    /// The published artifact URL template: where the viewer serves bytes.
    #[serde(default)]
    web: Web,
    /// The Discord platform, on when the section is there.
    discord: Option<Discord>,
    /// Where the tools are served.
    #[serde(default)]
    tools: Tools,
    /// The model that turns text into vectors, for recall by meaning.
    embedding: Option<Embedding>,
    /// Who decides whether a message not addressed to the bot wakes it.
    judge: Option<Judge>,
    /// What the bot does with its memory beyond the tools.
    #[serde(default)]
    memory: Memory,
    /// How long the sweep keeps its own bookkeeping before pruning it.
    #[serde(default)]
    dreaming: DreamingConf,
    /// The folder the file was read from: what a relative path in it is relative to.
    #[serde(skip)]
    home: Option<PathBuf>,
}

/// `[tools]`: the `tsukuyomi-toolserver`s that run the agent's tools.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Tools {
    /// One host's socket; `TSUKUYOMI_TOOLS` wins over it.
    socket: Option<PathBuf>,
    /// One host's WebSocket URL (`ws://` on loopback, `wss://` anywhere). At most one of
    /// this and `socket`.
    url: Option<String>,
    /// What a `url` host's TLS trusts and presents.
    #[serde(default)]
    tls: ToolsTls,
    /// Several hosts, one `[[tools.hosts]]` table each. At most one of this and
    /// `socket`/`url`.
    #[serde(default)]
    hosts: Vec<ToolsHost>,
}

/// `[tools.tls]` or `[[tools.hosts]] tls`: paths, never the certificate or key itself.
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolsTls {
    /// The CA certificate(s) the host's certificate is checked against. Absent: the public
    /// roots.
    ca_file: Option<PathBuf>,
    /// The client certificate presented to a host that asks (mTLS), with `key_file`.
    cert_file: Option<PathBuf>,
    /// That certificate's private key.
    key_file: Option<PathBuf>,
}

impl ToolsTls {
    /// Whether nothing is configured.
    fn is_empty(&self) -> bool {
        self.ca_file.is_none() && self.cert_file.is_none() && self.key_file.is_none()
    }

    /// The client TLS settings, refusing a certificate without its key (or the reverse).
    fn resolve(&self, owner: &str) -> Result<tsukuyomi_toolhost::ClientTls> {
        let tls = tsukuyomi_toolhost::ClientTls {
            ca_file: self.ca_file.clone(),
            cert_file: self.cert_file.clone(),
            key_file: self.key_file.clone(),
        };
        tls.check().map_err(|error| eyre!("{owner}: {error}"))?;
        Ok(tls)
    }
}

/// One `[[tools.hosts]]` entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ToolsHost {
    /// The host's socket, or its WebSocket URL: one of the two.
    socket: Option<PathBuf>,
    /// The host's WebSocket URL, for a host reached over the network.
    url: Option<String>,
    /// What a `url` host's TLS trusts and presents.
    #[serde(default)]
    tls: ToolsTls,
    /// The prefix its tools are advertised under when several hosts are merged; the host's
    /// own greeting name when unset.
    name: Option<String>,
}

/// Where one tool server is, and whether it was asked for.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolEndpoint {
    /// The transport and address.
    pub endpoint: tsukuyomi_toolhost::Endpoint,
    /// Whether someone named it — `TSUKUYOMI_TOOLS` or `[tools]` — so an endpoint that cannot
    /// be reached is an error rather than a run without tools.
    pub named: bool,
    /// The configured name of the host, when the entry gave one: what its tools are prefixed
    /// with in a merged catalog. Unset, the host's greeting name decides.
    pub name: Option<String>,
}

/// `[discord]`: the bot token's place. The section being there is what turns Discord on.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Discord {
    /// The variable the bot token is read from.
    env: Option<String>,
    /// The file the bot token is read from.
    file: Option<PathBuf>,
}

/// `[a2a]`: the HTTP wire, off unless `listen` says where.
///
/// Its token follows the provider rule — `env` or `file` names where it is, never the value —
/// and it is optional only on a loopback address: an agent that answers the network answers
/// callers with a token, or it does not start.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct A2a {
    /// The address to bind, such as `127.0.0.1:7420`.
    listen: Option<String>,
    /// The base URL the card advertises, when callers reach it by another name (a proxy, a
    /// hostname). Defaults to `http://` and the bound address.
    url: Option<String>,
    /// The variable the bearer token is read from.
    env: Option<String>,
    /// The file the bearer token is read from.
    file: Option<PathBuf>,
    /// The other agents this bot may call, by name: `[a2a.peers.kikuri]`.
    #[serde(default)]
    peers: BTreeMap<String, A2aPeer>,
}

/// `[a2a.peers.<name>]`: one remote agent, and where the token that reaches it lives.
///
/// The token follows the provider rule: `env` or `file` names where it is, never the
/// value — and neither names none, which calls the peer without one (a
/// peer with no token is handed to). `timeout` bounds one request to the peer.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct A2aPeer {
    /// Where the peer's card is read; the card names its JSON-RPC interface.
    url: Option<String>,
    /// The variable the bearer token is read from.
    env: Option<String>,
    /// The file the bearer token is read from.
    file: Option<PathBuf>,
    /// How long one request may take: `30s`, `2m`, … (`crate::duration`'s shapes).
    timeout: Option<String>,
}

/// The HTTP wire, resolved: where it binds, what it advertises, and the token it demands.
pub struct Listener {
    /// The address to bind.
    pub address: SocketAddr,
    /// The base URL the card names.
    pub url: String,
    /// The bearer token callers present, or `None` on a loopback address with none named.
    pub token: Option<String>,
}

impl std::fmt::Debug for Listener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Listener")
            .field("address", &self.address)
            .field("url", &self.url)
            .field("token", &self.token.as_ref().map(|_| "[redacted]"))
            .finish()
    }
}

/// `[webhook]`: the inbound wake endpoint, on when the section is there — the `[discord]`
/// rule, and the smallest faithful replacement for its old opt-in: naming a `listen` used
/// to be what turned it on, and the section's presence is that naming now that `/wake`
/// shares the `[a2a]` listener and has no address of its own. (Enabled iff a token source
/// were named instead would make the tokenless loopback endpoint unrepresentable.)
///
/// Its token follows the `[a2a]` rule — `env` or `file` names where it is, never the
/// value — and it is optional only when the shared `[a2a]` address is loopback: a wake
/// endpoint can make the bot speak in a named place, so an open one on the network is
/// refused at start.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Webhook {
    /// The variable the bearer token is read from.
    env: Option<String>,
    /// The file the bearer token is read from.
    file: Option<PathBuf>,
}

/// The webhook endpoint, resolved: the token it demands. It binds nothing: `/wake` is
/// served on the `[a2a]` listener, so there is no address here to resolve.
pub struct WebhookEndpoint {
    /// The bearer token callers present, or `None` when the shared `[a2a]` address is
    /// loopback and none is named.
    pub token: Option<String>,
}

impl std::fmt::Debug for WebhookEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookEndpoint")
            .field("token", &self.token.as_ref().map(|_| "[redacted]"))
            .finish()
    }
}

/// `[web]`: the published URL of an artifact, as a template.
///
/// The bot serves no artifact HTTP itself — `tsukuyomi-web` does, read-only,
/// on its own deploy. What the bot owns is the string its tool answers carry:
/// `url_template` with `{id}` in it, rendered per artifact. Absent, no URLs
/// are published and the answers are exactly what they were before.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Web {
    /// The template, such as `https://kaguya.cappuchino.xyz/{id}`; must
    /// contain `{id}`, validated when it resolves rather than per render.
    /// `TSUKUYOMI_WEB_URL_TEMPLATE` wins over it.
    url_template: Option<String>,
}

/// `[store]`: where the database is and which of its namespaces is ours.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Store {
    url: Option<String>,
    namespace: Option<String>,
    database: Option<String>,
}

/// `[agent]`: how the bot presents itself, before any conversation has said anything.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Agent {
    /// What the bot is called, as the prompt's first line says it.
    name: Option<String>,
    /// The bot's own folder: its `AGENTS.md`, its `skills/` and, if it wants one, its own
    /// `prompt.md.tera` (`prompt.rs`). A relative path is relative to this file's folder.
    folder: Option<PathBuf>,
    /// Other directories the bot's skills are found in, in the order listed: after the
    /// bot folder's own `skills/` and before the person's `~/.agents/skills`, so a
    /// skill found here beats the shipped one of the same name and loses to the bot
    /// folder's. Each entry is a directory holding skills (`<name>/SKILL.md`), like
    /// the bot folder's `skills/` itself. A relative path is relative to this file's
    /// folder, like `folder`; an entry that is not there is skipped, not an error.
    /// Config file only, like `persona_chars` below: no environment variable.
    #[serde(default)]
    skill_dirs: Vec<PathBuf>,
    /// Which entry of `[profiles]` this bot runs on.
    profile: Option<String>,
    /// The bot's admins, each a person address (`discord:@254542844197470209`) or, as allowed,
    /// a platform's own user id. They may use components meant for someone else.
    #[serde(default)]
    admins: Vec<String>,
    /// How much of `AGENTS.md` the prompt carries verbatim, in characters. Unset,
    /// the built-in limit; a smaller model on a small window can lower it.
    persona_chars: Option<usize>,
    /// How many skills the prompt lists. Unset, the built-in limit; a host with many
    /// skills can lower it rather than spend the window on the catalog.
    max_skills: Option<usize>,
}

/// `[provider.<name>]`: one model endpoint, and where the token that reaches it lives.
///
/// The token is never a value here, and there is no name it is guessed from: `env` and
/// `file` are the two ways to say where it is, one of them is required of a provider that
/// reaches an endpoint, and giving both is refused. `env` names a variable; `file` names a
/// path some other program keeps the secret in.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Provider {
    /// Where the endpoint is, such as `https://bifrost.example/v1`.
    endpoint: Option<String>,
    /// What the endpoint speaks. Spelling it out is what lets one client cover an
    /// OpenAI-shaped and an Anthropic-shaped server without guessing from the URL.
    api_type: ApiType,
    /// The variable the token is read from.
    env: Option<String>,
    /// The file the token is read from: the path, never the secret.
    file: Option<PathBuf>,
    /// Whether this endpoint takes only inline image data: URL-sourced image parts
    /// are fetched (and cached) by the bot and sent as base64 data URLs. Off by
    /// default, where a URL is handed to the provider to read.
    #[serde(default)]
    inline_images: bool,
}

impl Provider {
    /// This endpoint's token, read once from the one place the file named.
    ///
    /// The value is a secret. It is returned to the caller that constructs a client, and
    /// it is deliberately not a field of `Provider`, so nothing that prints this table can
    /// print it.
    fn token(&self, name: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<String> {
        match (&self.env, &self.file) {
            (Some(variable), Some(path)) => bail!(
                "provider `{name}` names both the variable {variable} and the file {}; \
                 a token comes from one place, so give one",
                path.display()
            ),
            (Some(variable), None) => from_env(&format!("provider `{name}`"), variable, env),
            (None, Some(path)) => from_file(&format!("provider `{name}`"), path),
            // A provider with no endpoint — `api_type = "dummy"` — is asked for no token,
            // so the requirement lives here, where one is read, rather than in the parse.
            (None, None) => bail!(
                "provider `{name}` names neither `env` nor `file`, so there is nowhere to \
                 read its token from: write `env = \"VAR\"` or `file = \"/path\"`"
            ),
        }
    }
}

/// `[profiles.<name>]`: a provider and a model, named once so a run can name the profile.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    /// The `[provider.<name>]` it uses.
    provider: String,
    /// The model id as that endpoint spells it.
    model: String,
    /// What sort of model this is: `language` (holds a conversation) or
    /// `decisions` (answers yes-or-no questions with probabilities, a
    /// judge). Unset derives it from the provider's `api_type`: a
    /// classifier wire is `decisions`, anything else is `language`.
    kind: Option<ProfileKind>,
    /// What that model can hold, in tokens.
    ///
    /// A profile that names it gets its conversation compacted to fit; one that does not is
    /// sent the whole conversation however long it gets, which is what a checkout starts as.
    /// Nothing can be derived from a model's name — a window is a number the endpoint's
    /// owner states, like the endpoint itself.
    context_window: Option<u64>,
    /// Whether this endpoint keeps a native JSON-schema constraint
    /// (`structured_output = true`): a request that carries an
    /// `output_schema` (the extractor's, a caller-supplied extractor in
    /// rig's pattern) is constrained by the provider instead of merely
    /// prompted, and it composes with tool calls instead of suppressing
    /// them. Unset is off — the plain `parse` posture, where the text is read
    /// and the schema is a nudge. Language profiles only: a `decisions`
    /// profile answers probabilities natively and takes no schema.
    structured_output: Option<bool>,
    /// How hard the model reasons before it answers, on a wire that lets the caller say:
    /// `off`, `minimal`, `low`, `medium`, `high`, `xhigh` or `max`. Unset, the endpoint's
    /// default. A wire or model that cannot honour it refuses the request and says why.
    reasoning_effort: Option<ReasoningEffort>,
}

/// `[profiles.<name>].reasoning_effort`: rig's portable levels, and `off`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    /// No reasoning.
    Off,
    /// The least the model offers.
    Minimal,
    /// Low.
    Low,
    /// Medium.
    Medium,
    /// High.
    High,
    /// Extra high.
    Xhigh,
    /// The most the model offers.
    Max,
}

impl ReasoningEffort {
    /// The option as rig's requests carry it.
    pub fn reasoning(self) -> rig_core::completion::Reasoning {
        use rig_core::completion::{Effort, Reasoning};
        match self {
            Self::Off => Reasoning::Off,
            Self::Minimal => Effort::Minimal.into(),
            Self::Low => Effort::Low.into(),
            Self::Medium => Effort::Medium.into(),
            Self::High => Effort::High.into(),
            Self::Xhigh => Effort::XHigh.into(),
            Self::Max => Effort::Max.into(),
        }
    }
}

/// `[profiles.<name>].kind`: what sort of model a profile names.
///
/// `language` is a model that holds a conversation — the bot's own model,
/// a chat judge, an extractor. `decisions` answers yes-or-no questions
/// about a state with probabilities and nothing else: a judge only, over
/// either classifier wire (`typesafe_system_one` for Jev/Kev/OpenRouter,
/// `openai_decisions` for OpenAI). Which wire is spoken still comes from
/// the provider's `api_type`; the kind says what the profile may be used
/// for, and a mismatch between the two is refused when the profile is
/// resolved rather than discovered mid-turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfileKind {
    /// A model that holds a conversation.
    #[default]
    Language,
    /// A classifier that answers questions with probabilities.
    Decisions,
}

impl ProfileKind {
    /// The name config writes.
    pub fn name(self) -> &'static str {
        match self {
            Self::Language => "language",
            Self::Decisions => "decisions",
        }
    }

    /// The kind a provider wire implies, when `kind` is left unset.
    pub fn implied_by(api_type: ApiType) -> Self {
        if api_type.classifies() {
            Self::Decisions
        } else {
            Self::Language
        }
    }

    /// Whether a profile of this kind may run on a wire of `api_type`.
    fn suits(self, api_type: ApiType) -> bool {
        match self {
            Self::Language => !api_type.classifies(),
            Self::Decisions => api_type.classifies(),
        }
    }
}

impl std::fmt::Display for ProfileKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

/// The profile a bot runs on, with the endpoint it names resolved: what `run` needs to
/// either construct a client or say precisely why it cannot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved<'a> {
    /// The `[profiles.<name>]` key, so a log line can say which one was chosen.
    pub profile: &'a str,
    /// The `[provider.<name>]` key it names: where its token is found.
    pub provider: &'a str,
    /// What sort of model this profile names, resolved against its wire.
    pub kind: ProfileKind,
    /// What the endpoint speaks.
    pub api_type: ApiType,
    /// Where it is, when the provider named one.
    pub endpoint: Option<&'a str>,
    /// The model id as that endpoint spells it.
    pub model: &'a str,
    /// What that model can hold, in tokens, when the profile says.
    pub context_window: Option<u64>,
    /// How hard it reasons, when the profile says.
    pub reasoning_effort: Option<ReasoningEffort>,
    /// Whether this endpoint keeps a native JSON-schema constraint, when
    /// the profile says so. See [`Profile::structured_output`].
    pub structured_output: bool,
    /// Whether URL image parts are fetched and sent inline, because the
    /// endpoint takes only data URLs. See [`Provider::inline_images`].
    pub inline_images: bool,
}

/// What a provider's wire is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApiType {
    /// OpenAI's `/chat/completions`.
    OpenaiChat,
    /// OpenAI's `/completions`.
    OpenaiCompletions,
    /// Anthropic's `/messages`.
    AnthropicMessages,
    /// TypeSafe's System One, `POST /systemone`: a decision model (Jev, or Kev on llama.cpp,
    /// or OpenRouter's route) that answers yes-or-no questions with probabilities. A judge,
    /// not a model that can hold a conversation.
    TypesafeSystemOne,
    /// OpenAI's Decisions API, `POST /decisions`: the same kind of judge, from OpenAI.
    OpenaiDecisions,
    /// No network at all: the offline stub, for a checkout with no endpoint to point at.
    Dummy,
}

impl ApiType {
    /// The name config writes.
    pub fn name(self) -> &'static str {
        match self {
            Self::OpenaiChat => "openai_chat",
            Self::OpenaiCompletions => "openai_completions",
            Self::AnthropicMessages => "anthropic_messages",
            Self::TypesafeSystemOne => "typesafe_system_one",
            Self::OpenaiDecisions => "openai_decisions",
            Self::Dummy => "dummy",
        }
    }

    /// Whether this wire is a classifier: it answers questions about a state, and cannot be
    /// the bot's own model.
    pub fn classifies(self) -> bool {
        matches!(self, Self::TypesafeSystemOne | Self::OpenaiDecisions)
    }
}

/// `[judge]`: the model asked whether a message that was not addressed to the bot is one it
/// should wake for (docs/parity.md, decision 10).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Judge {
    /// `main` (the bot's own model), a `[profiles.<name>]`, or `off` (every message wakes).
    model: String,
    /// The probability both of the judge's answers must reach for a wake.
    #[serde(default = "half")]
    threshold: f64,
}

fn half() -> f64 {
    0.5
}

/// `[memory]`: what the bot does with its store beyond the `recall` and `remember` tools.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Memory {
    /// Whether what the store says bears on a turn goes into its prompt, as the auto-recall
    /// does. On unless turned off.
    #[serde(default = "yes")]
    auto_recall: bool,
    /// `main`, a `[profiles.<name>]`, or `off`: the model a background sweep uses to read the
    /// transcript back for facts the bot did not save itself. Off unless named.
    extract: Option<String>,
    /// How often that sweep runs. A duration such as `30m`.
    extract_every: Option<String>,
}

fn yes() -> bool {
    true
}

/// `[dreaming]`: how long each kind of runtime row is kept before the
/// dream sweep prunes it, and how often that sweep runs. A window is a
/// duration such as `7d`, or `off` to keep a kind forever; unset keys take
/// the defaults [`Config::dreaming`] names.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct DreamingConf {
    /// Finished trace episodes (with their spans), kept this long.
    traces: Option<String>,
    /// Finished routine firings, kept this long.
    routine_runs: Option<String>,
    /// `step` raw payloads, kept this long before the payload is emptied.
    step_payloads: Option<String>,
    /// How often the dream sweep runs.
    every: Option<String>,
}

/// `[dreaming]`, resolved: a window of `None` is a kind kept forever, and
/// a sweep with every window `None` does not run at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DreamingSetting {
    /// Finished traces, with their spans, older than this go.
    pub traces: Option<std::time::Duration>,
    /// Routine firings no longer running, older than this go.
    pub routine_runs: Option<std::time::Duration>,
    /// `step` payloads older than this are emptied; the rows stand.
    pub step_payloads: Option<std::time::Duration>,
    /// How often the sweep looks.
    pub every: std::time::Duration,
}

impl DreamingSetting {
    /// Whether any window is on: with none on, the sweep would only look.
    pub fn enabled(&self) -> bool {
        self.traces.is_some() || self.routine_runs.is_some() || self.step_payloads.is_some()
    }
}

impl Default for Memory {
    fn default() -> Self {
        Self {
            auto_recall: true,
            extract: None,
            extract_every: None,
        }
    }
}

/// `[memory]`, resolved.
#[derive(Debug, Clone, PartialEq)]
pub struct MemorySetting<'a> {
    /// Whether a turn is given what the store says bears on it.
    pub auto_recall: bool,
    /// What reads the transcript back.
    pub extract: ExtractSetting<'a>,
    /// How often it looks at what is new.
    pub every: std::time::Duration,
}

/// `[memory].extract`, resolved.
#[derive(Debug, Clone, PartialEq)]
pub enum ExtractSetting<'a> {
    /// No pass: the bot's own `remember` is the only way into its memory.
    Off,
    /// The bot's own model reads each answered turn back.
    Main,
    /// A profile reads them back.
    Profile(Resolved<'a>),
}

/// `[judge]`, resolved.
#[derive(Debug, Clone, PartialEq)]
pub enum JudgeSetting<'a> {
    /// `off`, and no `[judge]` at all: every message wakes the bot, and the bot
    /// decides for itself whether to say anything.
    Off,
    /// `main`: the bot's own model judges.
    Main {
        /// See [`Judge::threshold`].
        threshold: f64,
    },
    /// A profile of its own judges.
    Profile {
        /// The judge's model.
        profile: Resolved<'a>,
        /// See [`Judge::threshold`].
        threshold: f64,
    },
}

/// `[embedding]`: an OpenAI-compatible `/embeddings` model, on one of the `[provider.*]`s.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Embedding {
    /// The `[provider.<name>]` that serves it: its endpoint and its token.
    provider: String,
    /// The model id as that endpoint spells it.
    model: String,
    /// Sent as `dimensions`, for a model that can answer narrower than it is.
    dimensions: Option<usize>,
}

/// The embedding model, resolved: what [`crate::embed::Embedder::new`] takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddingModel<'a> {
    /// The `[provider.<name>]` key: where its token is found.
    pub provider: &'a str,
    /// Where it is, when the provider named one.
    pub endpoint: Option<&'a str>,
    /// The model id.
    pub model: &'a str,
    /// The width to ask for, when given.
    pub dimensions: Option<usize>,
}

/// `[bus]`: where NATS listens, and who computes when a cron routine fires.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Bus {
    url: Option<String>,
    /// How cron routines are triggered: `nats` (JetStream MessageScheduler
    /// owns the timing) or `db_poll` (the clock polls SurrealDB and computes
    /// next fires itself). Interval routines poll in both shapes.
    scheduler_backend: Option<String>,
}

/// Who computes when a cron routine fires.
///
/// `nats` is the JetStream MessageScheduler (ADR-51): one holder message per
/// routine on its own subject in the schedules stream, fired by the server
/// into the wakes subject. It needs a NATS server at 2.14 or newer for
/// time-zoned cron (2.12 without zones) and a stream that allows message
/// schedules; the runtime creates that stream when it is missing.
/// `db_poll` is the older shape: the clock reads due routines from
/// SurrealDB and computes their next fires in-process. The routine rows are
/// the intent in both shapes; only the timing differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SchedulerBackend {
    /// NATS JetStream MessageScheduler owns cron timing.
    #[default]
    Nats,
    /// The clock polls SurrealDB and computes cron next-fires itself.
    DbPoll,
}

impl SchedulerBackend {
    /// The backend a value names, or why it names none.
    pub fn parse(value: &str) -> Result<Self> {
        match value.trim() {
            "nats" => Ok(Self::Nats),
            "db_poll" => Ok(Self::DbPoll),
            other => bail!(
                "scheduler_backend `{other}` is not one of `nats`, `db_poll`"
            ),
        }
    }

    /// The name config writes.
    pub fn name(&self) -> &'static str {
        match self {
            Self::Nats => "nats",
            Self::DbPoll => "db_poll",
        }
    }
}

impl Config {
    /// The file named by `TSUKUYOMI_CONFIG`, else the nearest [`FILE`], else nothing.
    ///
    /// A missing file is not an error — a deployment may configure everything it needs
    /// through the environment, and tests run where there is no file at all.
    pub fn load() -> Result<Self> {
        match locate()? {
            Some(path) => Self::from_file(&path),
            None => Ok(Self::default()),
        }
    }

    /// The sections of `fresh` that differ from this config in ways a running
    /// bot cannot adopt, by their file names (`store`, `agent`, …).
    ///
    /// The classification a reload signal (`bot::reload_config`) acts on, and
    /// the honest line is short: everything in the file is captured at
    /// startup — the store's identity, the platforms and their credentials
    /// and listen addresses, the prompt's name/folder/admins, the model
    /// profiles, the embedder, the judge, the dreaming policy — because the
    /// bot is assembled from it once (`bot::run_bot`) and its pieces hold
    /// what they were built with. What a reload applies live is not in the
    /// file at all: the `RUST_LOG` tracing filter (see `bot.rs`). A changed
    /// section here is therefore reported as *restart required*, never
    /// half-applied. Compared section by section as written (the file's own
    /// fields, before environment overrides): an override in the environment
    /// can make a file change moot, and reporting it is the safe direction.
    pub fn restart_required(&self, fresh: &Config) -> Vec<&'static str> {
        // Every section type derives `Debug` (Config itself does), and a
        // section is a plain value: its Debug text is its equality here.
        let changed =
            |a: &dyn std::fmt::Debug, b: &dyn std::fmt::Debug| format!("{a:?}") == format!("{b:?}");
        let mut groups = Vec::new();
        let mut group = |name: &'static str, same: bool| {
            if !same {
                groups.push(name);
            }
        };
        group("store", changed(&self.store, &fresh.store));
        group("bus", changed(&self.bus, &fresh.bus));
        group("agent", changed(&self.agent, &fresh.agent));
        group("provider", changed(&self.provider, &fresh.provider));
        group("profiles", changed(&self.profiles, &fresh.profiles));
        group("a2a", changed(&self.a2a, &fresh.a2a));
        group("web", changed(&self.web, &fresh.web));
        group("discord", changed(&self.discord, &fresh.discord));
        group("tools", changed(&self.tools, &fresh.tools));
        group("embedding", changed(&self.embedding, &fresh.embedding));
        group("judge", changed(&self.judge, &fresh.judge));
        group("memory", changed(&self.memory, &fresh.memory));
        group("dreaming", changed(&self.dreaming, &fresh.dreaming));
        groups
    }

    /// Read one file, whatever its name.
    pub fn from_file(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut config: Self =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        config.home = path.parent().map(Path::to_path_buf);
        Ok(config)
    }

    /// The store's address, resolved: environment, then file, then default.
    ///
    /// The credential is the exception that proves the rule — an environment variable or
    /// nothing, never a line in the file.
    pub fn store(&self) -> Result<SurrealConfig> {
        self.store_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller, so the order can be tested
    /// without writing a variable a whole test process shares.
    pub fn store_with(&self, env: &dyn Fn(&str) -> Option<String>) -> Result<SurrealConfig> {
        let Some(credential) = env("SURREALDB_AUTH").or_else(|| env("SURREAL_AUTH")) else {
            bail!(
                "no SURREALDB_AUTH (or SURREAL_AUTH) in the environment: the credential is \
                 never read from {}",
                FILE
            );
        };
        Ok(SurrealConfig {
            url: pick(env("SURREAL_URL"), self.store.url.as_deref(), DEFAULT_URL),
            namespace: pick(
                env("SURREAL_NS"),
                self.store.namespace.as_deref(),
                DEFAULT_NAMESPACE,
            ),
            database: pick(
                env("SURREAL_DB"),
                self.store.database.as_deref(),
                DEFAULT_DATABASE,
            ),
            auth: Auth::from_secret(&credential),
        })
    }

    /// What builds the system prompt: the bot's name, its folder and the skills found
    /// in `[agent].skill_dirs`, then those its person keeps in `~/.agents/skills`,
    /// then the ones tsukuyomi ships, last. A folder that is not there, or a template
    /// in it that does not render, is an error now rather than on the first turn; a
    /// skill directory that is not there is not — `discover` skips it (see
    /// `prompt::skill_dir_scopes`).
    pub fn prompt(&self) -> Result<Prompt> {
        let mut scopes = skill_dir_scopes(&self.skill_dirs());
        scopes.extend(user_scopes());
        let shipped_root = shipped_root();
        if let Some(root) = &shipped_root {
            scopes
                .push(shipped(root).with_context(|| {
                    format!("writing tsukuyomi's skills to {}", root.display())
                })?);
        }
        let mut prompt = Prompt::new(self.agent.name.clone(), self.folder(), scopes)?;
        if let Some(root) = shipped_root {
            prompt = prompt.with_shipped_root(root);
        }
        if let Some(chars) = self.agent.persona_chars {
            prompt = prompt.with_persona_chars(chars);
        }
        if let Some(count) = self.agent.max_skills {
            prompt = prompt.with_max_skills(count);
        }
        Ok(prompt)
    }

    /// The people `[agent].admins` names.
    pub fn admins(&self) -> &[String] {
        &self.agent.admins
    }

    /// The bot folder, `[agent].folder`, a relative one resolved against this file's folder.
    pub fn folder(&self) -> Option<PathBuf> {
        self.agent.folder.as_ref().map(|folder| match &self.home {
            Some(home) if folder.is_relative() => home.join(folder),
            _ => folder.clone(),
        })
    }

    /// The directories `[agent].skill_dirs` names, in the order listed, a relative one
    /// resolved against this file's folder — exactly as [`Config::folder`] resolves
    /// the bot folder. Entries are passed through whether or not they exist yet.
    pub fn skill_dirs(&self) -> Vec<PathBuf> {
        self.agent
            .skill_dirs
            .iter()
            .map(|dir| match &self.home {
                Some(home) if dir.is_relative() => home.join(dir),
                _ => dir.clone(),
            })
            .collect()
    }

    /// The profile this bot runs on, with the provider it names.
    ///
    /// The default is the one `[agent].profile` names, else `main`, else the only profile
    /// there is — and nothing configured at all is the dummy, which is what a checkout
    /// starts as.
    pub fn profile(&self) -> Result<Option<Resolved<'_>>> {
        if self.profiles.is_empty() {
            return Ok(None);
        }
        let name = match (&self.agent.profile, self.profiles.len()) {
            (Some(named), _) => named.as_str(),
            (None, 1) => self.profiles.keys().next().expect("one profile").as_str(),
            (None, _) => DEFAULT_PROFILE,
        };
        self.profile_named(name).map(Some)
    }

    /// `[profiles.<name>]`, with the provider it names.
    pub fn profile_named(&self, name: &str) -> Result<Resolved<'_>> {
        let Some((name, profile)) = self.profiles.get_key_value(name) else {
            bail!(
                "no `[profiles.{name}]` in the configuration: {} is/are configured",
                self.profiles.keys().cloned().collect::<Vec<_>>().join(", ")
            );
        };
        if profile.context_window == Some(0) {
            bail!(
                "profile `{name}` names a `context_window` of 0 tokens, which leaves no room \
                 for a conversation: name what the model holds, or leave it out"
            );
        }
        let Some(provider) = self.provider.get(&profile.provider) else {
            bail!(
                "profile `{name}` names provider `{}`, which has no `[provider.{}]`",
                profile.provider,
                profile.provider
            );
        };
        // The kind, settled once here: named, or implied by the wire it
        // will actually speak. A name that contradicts the wire is refused
        // now — a `language` profile over a classifier provider could never
        // hold a conversation, and a `decisions` profile over a chat wire
        // has no probabilities to give.
        let kind = profile.kind.unwrap_or_else(|| ProfileKind::implied_by(provider.api_type));
        if !kind.suits(provider.api_type) {
            bail!(
                "profile `{name}` is kind `{kind}` but its provider `{}` speaks `{}`: \
                 a `{kind}` profile needs {}, and this provider is {} ",
                profile.provider,
                provider.api_type.name(),
                match kind {
                    ProfileKind::Language => "a language wire (openai_chat, anthropic_messages or dummy)",
                    ProfileKind::Decisions => "a classifier wire (typesafe_system_one or openai_decisions)",
                },
                provider.api_type.name(),
            );
        }
        // Structured output is a language-wire declaration only.
        if profile.structured_output == Some(true) && kind != ProfileKind::Language {
            bail!(
                "profile `{name}` is kind `{kind}` but sets `structured_output = true`: \
                 only a `language` profile can constrain an answer to a schema",
            );
        }
        Ok(Resolved {
            profile: name.as_str(),
            provider: profile.provider.as_str(),
            kind,
            api_type: provider.api_type,
            endpoint: provider.endpoint.as_deref(),
            model: profile.model.as_str(),
            context_window: profile.context_window,
            reasoning_effort: profile.reasoning_effort,
            structured_output: profile.structured_output.unwrap_or(false),
            inline_images: provider.inline_images,
        })
    }

    /// `[profiles.<name>]` as the `provider/model` a task row names: the
    /// same resolution [`profile_named`](Self::profile_named) gives the
    /// bot's own profile, for a routine that asks for a different one.
    pub fn profile_model(&self, name: &str) -> Result<String> {
        let resolved = self.profile_named(name)?;
        Ok(format!("{}/{}", resolved.provider, resolved.model))
    }

    /// Every profile's `provider/model`, by name, for whoever must resolve
    /// a stored profile name later (the clock, at a routine's firing).
    /// A profile that does not resolve is left out: at fire time it is
    /// indistinguishable from a name that was never configured, and the
    /// firing falls back to the default model rather than failing.
    pub fn profile_models(&self) -> BTreeMap<String, String> {
        self.profiles
            .keys()
            .filter_map(|name| {
                self.profile_model(name)
                    .ok()
                    .map(|model| (name.clone(), model))
            })
            .collect()
    }

    /// Who decides whether a message that was not addressed to the bot wakes it.
    pub fn judge(&self) -> Result<JudgeSetting<'_>> {
        let Some(judge) = &self.judge else {
            return Ok(JudgeSetting::Off);
        };
        if !(0.0..=1.0).contains(&judge.threshold) {
            bail!(
                "`[judge].threshold` is {}; it is a probability, between 0 and 1",
                judge.threshold
            );
        }
        Ok(match judge.model.as_str() {
            "off" => JudgeSetting::Off,
            "main" => JudgeSetting::Main {
                threshold: judge.threshold,
            },
            profile => JudgeSetting::Profile {
                profile: self.profile_named(profile)?,
                threshold: judge.threshold,
            },
        })
    }

    /// What the bot does with its memory beyond the tools.
    pub fn memory(&self) -> Result<MemorySetting<'_>> {
        let extract = match self.memory.extract.as_deref() {
            None | Some("off" | "") => ExtractSetting::Off,
            Some("main") => ExtractSetting::Main,
            Some(profile) => ExtractSetting::Profile(self.profile_named(profile)?),
        };
        let every = match self.memory.extract_every.as_deref() {
            None => std::time::Duration::from_secs(30 * 60),
            Some(text) => crate::duration::parse(text)
                .map_err(|why| stable_eyre::eyre::eyre!("`[memory].extract_every`: {why}"))?
                .to_std()
                .unwrap_or(std::time::Duration::ZERO),
        };
        if every.is_zero() {
            bail!("`[memory].extract_every` must be longer than zero");
        }
        Ok(MemorySetting {
            auto_recall: self.memory.auto_recall,
            extract,
            every,
        })
    }

    /// How long the dream sweep keeps each kind of row: the environment
    /// (`TSUKUYOMI_DREAMING_TRACES`, `_ROUTINE_RUNS`, `_STEP_PAYLOADS`,
    /// `_EVERY`), then the file, then the defaults — traces and routine
    /// runs seven days (`SPAN_RETENTION_DAYS`),
    /// step payloads thirty days, and a sweep every hour.
    /// `off` keeps a kind forever. A window of zero is refused rather than
    /// believed: it would prune everything finished, and `off` already
    /// says "keep it" without the ambiguity.
    pub fn dreaming(&self) -> Result<DreamingSetting> {
        self.dreaming_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller.
    pub fn dreaming_with(&self, env: &dyn Fn(&str) -> Option<String>) -> Result<DreamingSetting> {
        use std::time::Duration;
        let window = |key: &str, file: &Option<String>, set: &str, days: u64| -> Result<Option<Duration>> {
            let value = pick(env(set), file.as_deref(), "");
            if value.is_empty() {
                return Ok(Some(Duration::from_secs(days * 86_400)));
            }
            if value == "off" {
                return Ok(None);
            }
            let span = crate::duration::parse(&value)
                .map_err(|why| stable_eyre::eyre::eyre!("`[dreaming].{key}`: {why}; write a duration such as `7d`, or `off`"))?;
            let span = span.to_std().unwrap_or(Duration::ZERO);
            if span.is_zero() {
                bail!("`[dreaming].{key}` is zero; name a window, or `off` to keep it forever");
            }
            Ok(Some(span))
        };
        let every_text = pick(env("TSUKUYOMI_DREAMING_EVERY"), self.dreaming.every.as_deref(), "1h");
        let every = crate::duration::parse(&every_text)
            .map_err(|why| stable_eyre::eyre::eyre!("`[dreaming].every`: {why}"))?
            .to_std()
            .unwrap_or(std::time::Duration::ZERO);
        if every.is_zero() {
            bail!("`[dreaming].every` must be longer than zero");
        }
        Ok(DreamingSetting {
            traces: window("traces", &self.dreaming.traces, "TSUKUYOMI_DREAMING_TRACES", 7)?,
            routine_runs: window(
                "routine_runs",
                &self.dreaming.routine_runs,
                "TSUKUYOMI_DREAMING_ROUTINE_RUNS",
                7,
            )?,
            step_payloads: window(
                "step_payloads",
                &self.dreaming.step_payloads,
                "TSUKUYOMI_DREAMING_STEP_PAYLOADS",
                30,
            )?,
            every,
        })
    }

    /// The token `[provider.<name>]` points at.
    ///
    /// The provider says where it is — `env` or `file` — and there is no derived name to
    /// fall back on. The value never appears in an error message or a log line; only the
    /// place it was looked for does.
    pub fn provider_token(&self, provider: &str) -> Result<String> {
        self.provider_token_with(provider, &|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller, so the source can be tested
    /// without writing a variable a whole test process shares.
    pub fn provider_token_with(
        &self,
        provider: &str,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<String> {
        let Some(entry) = self.provider.get(provider) else {
            let configured: Vec<&str> = self.provider.keys().map(String::as_str).collect();
            bail!(
                "no `[provider.{provider}]` in the configuration: {}",
                if configured.is_empty() {
                    "none is configured at all".to_string()
                } else {
                    format!("`{}` is/are", configured.join("`, `"))
                }
            );
        };
        entry.token(provider, env)
    }

    /// The HTTP wire, or `None` when nothing says where it listens.
    ///
    /// `TSUKUYOMI_A2A_LISTEN` wins over `[a2a].listen`, like every other setting. A
    /// non-loopback address with no token is refused rather than served open.
    pub fn a2a(&self) -> Result<Option<Listener>> {
        self.a2a_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller.
    pub fn a2a_with(&self, env: &dyn Fn(&str) -> Option<String>) -> Result<Option<Listener>> {
        let Some(listen) = env("TSUKUYOMI_A2A_LISTEN")
            .filter(|value| !value.is_empty())
            .or_else(|| self.a2a.listen.clone())
        else {
            return Ok(None);
        };
        let address: SocketAddr = listen
            .parse()
            .with_context(|| format!("[a2a] listen = {listen:?} is not an address and port"))?;
        let token = match (&self.a2a.env, &self.a2a.file) {
            (Some(variable), Some(path)) => bail!(
                "[a2a] names both the variable {variable} and the file {}; a token comes from \
                 one place, so give one",
                path.display()
            ),
            (Some(variable), None) => Some(from_env("[a2a]", variable, env)?),
            (None, Some(path)) => Some(from_file("[a2a]", path)?),
            (None, None) => None,
        };
        if token.is_none() && !address.ip().is_loopback() {
            bail!(
                "[a2a] listens on {address}, which is not loopback, and names no token: write \
                 `env = \"VAR\"` or `file = \"/path\"` so callers have to present one"
            );
        }
        let url = self
            .a2a
            .url
            .clone()
            .unwrap_or_else(|| format!("http://{address}"));
        Ok(Some(Listener {
            address,
            url,
            token,
        }))
    }

    /// The webhook wake endpoint, or `None` when `[webhook]` is not there.
    ///
    /// The section being there is the opt-in (see [`Webhook`]); there is no
    /// `TSUKUYOMI_WEBHOOK_LISTEN` and no listen of its own — `/wake` is served on the
    /// `[a2a]` listener. A tokenless endpoint is refused unless that shared address is
    /// loopback — the `[a2a]` rule, for the same reason: a wake can make the bot speak.
    /// A section with no `[a2a]` listener to share is refused too, loudly, rather than
    /// the endpoint silently vanishing.
    pub fn webhook(&self) -> Result<Option<WebhookEndpoint>> {
        self.webhook_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller.
    pub fn webhook_with(
        &self,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Option<WebhookEndpoint>> {
        let Some(webhook) = &self.webhook else {
            return Ok(None);
        };
        let token = match (&webhook.env, &webhook.file) {
            (Some(variable), Some(path)) => bail!(
                "[webhook] names both the variable {variable} and the file {}; a token comes from \
                 one place, so give one",
                path.display()
            ),
            (Some(variable), None) => Some(from_env("[webhook]", variable, env)?),
            (None, Some(path)) => Some(from_file("[webhook]", path)?),
            (None, None) => None,
        };
        let Some(shared) = self.a2a_with(env)? else {
            bail!(
                "[webhook] is set, but no [a2a] listen address (or TSUKUYOMI_A2A_LISTEN) names \
                 the listener /wake shares: give [a2a] a `listen`, or drop the [webhook] section"
            );
        };
        if token.is_none() && !shared.address.ip().is_loopback() {
            bail!(
                "[webhook] shares the [a2a] listener at {}, which is not loopback, and names no \
                 token: write `env = \"VAR\"` or `file = \"/path\"` so callers have to present one",
                shared.address
            );
        }
        Ok(Some(WebhookEndpoint { token }))
    }

    /// The published artifact URL template, or `None` when no URLs are
    /// published — the section absent, or present without the key.
    ///
    /// `TSUKUYOMI_WEB_URL_TEMPLATE` wins over `[web].url_template`, like every
    /// other setting. A template is refused rather than rendered when it does
    /// not contain `{id}`: the startup that resolves this (the memory tools'
    /// wiring) is where a typoed template surfaces, since every artifact
    /// answer would otherwise carry the same useless URL forever.
    pub fn web_url_template(&self) -> Result<Option<String>> {
        self.web_url_template_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller.
    pub fn web_url_template_with(
        &self,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Option<String>> {
        let template = pick(
            env("TSUKUYOMI_WEB_URL_TEMPLATE"),
            self.web.url_template.as_deref(),
            "",
        );
        let template = template.trim();
        if template.is_empty() {
            return Ok(None);
        }
        if !template.contains("{id}") {
            bail!(
                "`[web].url_template` is {template:?}; it must contain `{{id}}`, such as \
                 `https://kaguya.example/{{id}}` — without it every artifact would carry the same URL"
            );
        }
        Ok(Some(template.to_string()))
    }

    /// The other agents this bot may call, resolved: `[a2a.peers.<name>]` with each
    /// peer's token read from the place it names, and its request timeout settled
    /// (30 s unless `timeout` says otherwise).
    ///
    /// A peer with no `url`, with both token places named, or with a timeout that is
    /// not a duration longer than zero, is refused by name — a peer nobody can reach
    /// must not quietly vanish from the tool the model is told about.
    pub fn a2a_peers(&self) -> Result<Vec<crate::platforms::a2a_client::Peer>> {
        self.a2a_peers_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller.
    pub fn a2a_peers_with(
        &self,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Vec<crate::platforms::a2a_client::Peer>> {
        let mut peers = Vec::with_capacity(self.a2a.peers.len());
        for (name, peer) in &self.a2a.peers {
            let owner = format!("`[a2a.peers.{name}]`");
            let url = peer
                .url
                .as_deref()
                .filter(|url| !url.trim().is_empty())
                .ok_or_else(|| {
                    stable_eyre::eyre::eyre!("{owner} has no `url`: name where the peer's card is")
                })?
                .to_string();
            let token = match (&peer.env, &peer.file) {
                (Some(variable), Some(path)) => bail!(
                    "{owner} names both the variable {variable} and the file {}; a token \
                     comes from one place, so give one",
                    path.display()
                ),
                (Some(variable), None) => Some(from_env(&owner, variable, env)?),
                (None, Some(path)) => Some(from_file(&owner, path)?),
                (None, None) => None,
            };
            let timeout = match peer.timeout.as_deref() {
                None => std::time::Duration::from_secs(30),
                Some(text) => {
                    let parsed = crate::duration::parse(text)
                        .map_err(|why| stable_eyre::eyre::eyre!("{owner} `timeout`: {why}"))?;
                    parsed
                        .to_std()
                        .ok()
                        .filter(|timeout| !timeout.is_zero())
                        .ok_or_else(|| {
                            stable_eyre::eyre::eyre!(
                                "{owner} `timeout` is {text:?}; it must be longer than zero"
                            )
                        })?
                }
            };
            peers.push(crate::platforms::a2a_client::Peer {
                name: name.clone(),
                url,
                token,
                timeout,
            });
        }
        Ok(peers)
    }

    /// The Discord bot token, or `None` when there is no `[discord]` section.
    pub fn discord(&self) -> Result<Option<String>> {
        self.discord_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller.
    pub fn discord_with(&self, env: &dyn Fn(&str) -> Option<String>) -> Result<Option<String>> {
        let Some(discord) = &self.discord else {
            return Ok(None);
        };
        let token = match (&discord.env, &discord.file) {
            (Some(variable), Some(path)) => bail!(
                "[discord] names both the variable {variable} and the file {}; a token comes \
                 from one place, so give one",
                path.display()
            ),
            (Some(variable), None) => from_env("[discord]", variable, env)?,
            (None, Some(path)) => from_file("[discord]", path)?,
            (None, None) => bail!(
                "[discord] names neither `env` nor `file`, so there is no bot token to connect \
                 with: write `env = \"VAR\"` or `file = \"/path\"`, or remove the section"
            ),
        };
        Ok(Some(token))
    }

    /// Where the tool servers are: `TSUKUYOMI_TOOLS` (sockets separated by `:`, or WebSocket
    /// URLs separated by `,`), then `[[tools.hosts]]`, then `[tools] socket`/`url`, then
    /// the socket a `tsukuyomi-toolserver` serves when told nothing.
    pub fn tool_hosts(&self) -> Result<Vec<ToolEndpoint>> {
        self.tool_hosts_with(
            &|name| std::env::var(name).ok(),
            tsukuyomi_toolhost::default_socket(),
        )
    }

    /// The same, with the environment and the default supplied by the caller.
    pub fn tool_hosts_with(
        &self,
        env: &dyn Fn(&str) -> Option<String>,
        default: PathBuf,
    ) -> Result<Vec<ToolEndpoint>> {
        if let Some(exported) = env("TSUKUYOMI_TOOLS").filter(|hosts| !hosts.is_empty()) {
            // A value with a scheme is URLs, comma-separated because a URL itself has
            // colons; anything else is the socket list it has always been.
            let hosts: Vec<ToolEndpoint> = if exported.contains("://") {
                let tls = self.tools.tls.resolve("[tools.tls]")?;
                exported
                    .split(',')
                    .map(str::trim)
                    .filter(|url| !url.is_empty())
                    .map(|url| ToolEndpoint {
                        endpoint: tsukuyomi_toolhost::Endpoint::WebSocket {
                            url: url.to_string(),
                            tls: tls.clone(),
                        },
                        named: true,
                        name: None,
                    })
                    .collect()
            } else {
                exported
                    .split(':')
                    .filter(|socket| !socket.is_empty())
                    .map(|socket| ToolEndpoint {
                        endpoint: tsukuyomi_toolhost::Endpoint::Unix(PathBuf::from(socket)),
                        named: true,
                        name: None,
                    })
                    .collect()
            };
            if !hosts.is_empty() {
                return Ok(hosts);
            }
        }
        if self.tools.socket.is_some() && self.tools.url.is_some() {
            bail!("[tools] names both socket and url; give one");
        }
        if (self.tools.socket.is_some() || self.tools.url.is_some()) && !self.tools.hosts.is_empty()
        {
            bail!(
                "[tools] names both a single host and hosts; give one, or list every host \
                 under [[tools.hosts]]"
            );
        }
        if !self.tools.hosts.is_empty() {
            return self
                .tools
                .hosts
                .iter()
                .map(|host| {
                    let endpoint = match (&host.socket, &host.url) {
                        (Some(socket), None) => {
                            if !host.tls.is_empty() {
                                bail!(
                                    "[[tools.hosts]] names tls settings for the socket {}; \
                                     tls is for a url host",
                                    socket.display()
                                );
                            }
                            tsukuyomi_toolhost::Endpoint::Unix(socket.clone())
                        }
                        (None, Some(url)) => tsukuyomi_toolhost::Endpoint::WebSocket {
                            url: url.clone(),
                            tls: host.tls.resolve(&format!("[[tools.hosts]] {url}"))?,
                        },
                        (Some(_), Some(_)) => {
                            bail!("[[tools.hosts]] names both socket and url; give one")
                        }
                        (None, None) => {
                            bail!("[[tools.hosts]] names neither socket nor url; give one")
                        }
                    };
                    Ok(ToolEndpoint {
                        endpoint,
                        named: true,
                        name: host.name.clone(),
                    })
                })
                .collect();
        }
        if let Some(url) = &self.tools.url {
            return Ok(vec![ToolEndpoint {
                endpoint: tsukuyomi_toolhost::Endpoint::WebSocket {
                    url: url.clone(),
                    tls: self.tools.tls.resolve("[tools.tls]")?,
                },
                named: true,
                name: None,
            }]);
        }
        if !self.tools.tls.is_empty() {
            bail!("[tools] names tls settings without a url host; tls is for a url host");
        }
        Ok(match &self.tools.socket {
            Some(socket) => vec![ToolEndpoint {
                endpoint: tsukuyomi_toolhost::Endpoint::Unix(socket.clone()),
                named: true,
                name: None,
            }],
            None => vec![ToolEndpoint {
                endpoint: tsukuyomi_toolhost::Endpoint::Unix(default),
                named: false,
                name: None,
            }],
        })
    }

    /// Where the bus is, resolved the same way.
    pub fn bus_url(&self) -> String {
        self.bus_url_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller.
    pub fn bus_url_with(&self, env: &dyn Fn(&str) -> Option<String>) -> String {
        pick(env("NATS_URL"), self.bus.url.as_deref(), DEFAULT_BUS)
    }

    /// Who computes cron fires, resolved the same way: `TSUKUYOMI_SCHEDULER_BACKEND`,
    /// then `[bus].scheduler_backend`, then `nats`.
    pub fn scheduler_backend(&self) -> Result<SchedulerBackend> {
        self.scheduler_backend_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller.
    pub fn scheduler_backend_with(
        &self,
        env: &dyn Fn(&str) -> Option<String>,
    ) -> Result<SchedulerBackend> {
        let value = pick(
            env("TSUKUYOMI_SCHEDULER_BACKEND"),
            self.bus.scheduler_backend.as_deref(),
            SchedulerBackend::Nats.name(),
        );
        SchedulerBackend::parse(&value)
    }

    /// The embedding model, or `None` when there is no `[embedding]`: then recall matches
    /// words alone.
    pub fn embedding(&self) -> Result<Option<EmbeddingModel<'_>>> {
        let Some(embedding) = &self.embedding else {
            return Ok(None);
        };
        let Some(provider) = self.provider.get(&embedding.provider) else {
            bail!(
                "`[embedding]` names provider `{}`, which has no `[provider.{}]`",
                embedding.provider,
                embedding.provider
            );
        };
        if provider.api_type != ApiType::OpenaiChat {
            bail!(
                "`[embedding]` names provider `{}`, whose api_type is not `openai_chat`: \
                 embeddings are asked of an OpenAI-compatible `/embeddings`",
                embedding.provider
            );
        }
        if embedding.dimensions == Some(0) {
            bail!("`[embedding].dimensions` is 0; name a width, or leave it out");
        }
        Ok(Some(EmbeddingModel {
            provider: embedding.provider.as_str(),
            endpoint: provider.endpoint.as_deref(),
            model: embedding.model.as_str(),
            dimensions: embedding.dimensions,
        }))
    }
}

/// One value: the environment when it says something, else the file, else the default.
fn pick(env: Option<String>, file: Option<&str>, default: &str) -> String {
    env.filter(|value| !value.is_empty())
        .or_else(|| file.map(str::to_string))
        .unwrap_or_else(|| default.to_string())
}

/// A token read out of a variable, for `owner` (`provider \`bifrost\``, `[a2a]`).
///
/// An unset variable and an empty one are the same answer: there is no token there, and
/// saying which variable was read is the whole point of the message.
fn from_env(owner: &str, variable: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<String> {
    let value = env(variable).unwrap_or_default();
    let value = value.trim();
    if value.is_empty() {
        bail!("{owner} reads its token from the variable {variable}, and it is not set");
    }
    Ok(value.to_string())
}

/// A token read out of a file: the path was named, the secret was not.
fn from_file(owner: &str, path: &Path) -> Result<String> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("{owner} reads its token from {}", path.display()))?;
    let value = text.trim();
    if value.is_empty() {
        bail!(
            "{owner} reads its token from {}, and that file is empty",
            path.display()
        );
    }
    Ok(value.to_string())
}

/// The file `TSUKUYOMI_CONFIG` names, or the nearest [`FILE`] up the directory tree.
///
/// Up the tree because a crate's tests run inside that crate, and `cargo run` from a
/// workspace member should find the one file at the root, not a copy per crate.
fn locate() -> Result<Option<PathBuf>> {
    if let Some(named) = std::env::var_os("TSUKUYOMI_CONFIG") {
        let path = PathBuf::from(named);
        if !path.is_file() {
            bail!(
                "TSUKUYOMI_CONFIG names {}, which is not a file",
                path.display()
            );
        }
        return Ok(Some(path));
    }
    let mut directory = std::env::current_dir().context("the current directory")?;
    loop {
        let candidate = directory.join(FILE);
        if candidate.is_file() {
            return Ok(Some(candidate));
        }
        if !directory.pop() {
            return Ok(None);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file's text, as `Config` reads it.
    fn config(text: &str) -> Config {
        toml::from_str(text).expect("the file parses")
    }

    /// An environment from pairs.
    fn env(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_string())
        }
    }

    #[test]
    fn a_profile_can_be_named_or_left_to_the_only_one_there_is() {
        let one = config(
            "[provider.local]\napi_type = \"dummy\"\n\n[profiles.solo]\nprovider = \"local\"\nmodel = \"m\"\n",
        );
        let resolved = one.profile().expect("a profile").expect("one");
        assert_eq!(resolved.profile, "solo");
        assert_eq!(resolved.api_type, ApiType::Dummy);
        assert_eq!(resolved.endpoint, None);
        assert_eq!(resolved.model, "m");

        let named = config(
            "[provider.bifrost]\nendpoint = \"https://b.example\"\napi_type = \"openai_chat\"\n\
             \n[profiles.main]\nprovider = \"bifrost\"\nmodel = \"a/b\"\n\
             \n[profiles.coder]\nprovider = \"bifrost\"\nmodel = \"c/d\"\n\
             \n[agent]\nprofile = \"coder\"\n",
        );
        let resolved = named.profile().expect("a profile").expect("one");
        assert_eq!(resolved.profile, "coder");
        assert_eq!(resolved.endpoint, Some("https://b.example"));
        assert_eq!(resolved.model, "c/d");
    }

    #[test]
    fn a_provider_may_ask_for_inline_images() {
        // The setting exists only to reach the provider that builds requests;
        // a dropped mapping would leave it silently doing nothing.
        let plain = config(
            "[provider.local]\napi_type = \"dummy\"\n\n[profiles.solo]\nprovider = \"local\"\nmodel = \"m\"\n",
        );
        assert!(
            !plain
                .profile()
                .expect("a profile")
                .expect("one")
                .inline_images
        );
        let inlining = config(
            "[provider.subq]\nendpoint = \"https://s.example/v1\"\napi_type = \"openai_chat\"\n\
             inline_images = true\n\n[profiles.main]\nprovider = \"subq\"\nmodel = \"savant\"\n",
        );
        assert!(
            inlining
                .profile()
                .expect("a profile")
                .expect("one")
                .inline_images,
            "the endpoint's setting reaches the resolved profile"
        );
    }

    #[test]
    fn skill_dirs_resolve_against_the_config_files_folder_like_the_bot_folder() {
        // `home` is only set by `from_file`, so this reads a real file: a relative
        // entry joins the file's folder, an absolute one stands as written, and the
        // listed order is kept (it is the scopes' order).
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("tsukuyomi.toml");
        std::fs::write(
            &path,
            "[agent]\nskill_dirs = [\"extra\", \"/opt/skills\", \"more/shared\"]\n",
        )
        .unwrap();
        let config = Config::from_file(&path).expect("the file reads");
        assert_eq!(
            config.skill_dirs(),
            [
                folder.path().join("extra"),
                PathBuf::from("/opt/skills"),
                folder.path().join("more/shared"),
            ]
        );
    }

    #[test]
    fn a_profile_may_say_how_much_the_model_holds() {
        let plain = config(
            "[provider.local]\napi_type = \"dummy\"\n\n[profiles.solo]\nprovider = \"local\"\nmodel = \"m\"\n",
        );
        assert_eq!(
            plain
                .profile()
                .expect("a profile")
                .expect("one")
                .context_window,
            None,
            "a profile without a window is not compacted"
        );

        let sized = config(
            "[provider.local]\napi_type = \"dummy\"\n\n[profiles.solo]\nprovider = \"local\"\n\
             model = \"m\"\ncontext_window = 200000\n",
        );
        assert_eq!(
            sized
                .profile()
                .expect("a profile")
                .expect("one")
                .context_window,
            Some(200_000)
        );
    }

    #[test]
    fn a_window_of_no_tokens_is_refused_rather_than_believed() {
        let broken = config(
            "[provider.local]\napi_type = \"dummy\"\n\n[profiles.solo]\nprovider = \"local\"\n\
             model = \"m\"\ncontext_window = 0\n",
        );
        let error = broken.profile().expect_err("a window of nothing");
        let said = error.to_string();
        assert!(said.contains("context_window"), "{said}");
    }

    #[test]
    fn a_profile_that_names_a_provider_nobody_defined_says_both_names() {
        let broken = config("[profiles.coder]\nprovider = \"bifrost\"\nmodel = \"c/d\"\n");
        let refused = broken
            .profile()
            .expect_err("a provider is missing")
            .to_string();
        assert!(
            refused.contains("coder") && refused.contains("bifrost"),
            "{refused}"
        );
    }

    #[test]
    fn a_provider_names_the_variable_its_token_lives_in() {
        let file = config(
            "[provider.my-local]\nendpoint = \"https://b.example\"\napi_type = \"openai_chat\"\n\
             env = \"BIFROST_KEY\"\n",
        );
        assert_eq!(
            file.provider_token_with("my-local", &env(&[("BIFROST_KEY", "  from-env \n")]))
                .expect("a token"),
            "from-env"
        );
        // A variable that is not set is not an empty token: the message names the one it
        // looked for, and the provider it was looking for it for.
        let refused = file
            .provider_token_with("my-local", &env(&[]))
            .expect_err("no token")
            .to_string();
        assert!(refused.contains("BIFROST_KEY"), "{refused}");
    }

    #[test]
    fn a_provider_can_name_a_file_its_token_lives_in() {
        let directory = tempfile::tempdir().expect("a directory");
        let path = directory.path().join("bifrost.token");
        std::fs::write(&path, "from-file\n").expect("a token");
        let file = config(&format!(
            "[provider.bifrost]\napi_type = \"openai_chat\"\nfile = \"{}\"\n",
            path.display()
        ));
        assert_eq!(
            file.provider_token_with("bifrost", &env(&[]))
                .expect("a token"),
            "from-file"
        );
    }

    #[test]
    fn a_provider_that_names_both_places_is_refused_with_both() {
        let file = config(
            "[provider.bifrost]\napi_type = \"openai_chat\"\nenv = \"K\"\nfile = \"/tmp/k\"\n",
        );
        let refused = file
            .provider_token_with("bifrost", &env(&[("K", "x")]))
            .expect_err("two places")
            .to_string();
        assert!(
            refused.contains("K") && refused.contains("/tmp/k"),
            "{refused}"
        );
    }

    #[test]
    fn a_provider_that_names_no_source_is_refused_rather_than_guessed() {
        let file = config("[provider.bifrost]\napi_type = \"openai_chat\"\n");
        // A variable that looks derived is not consulted: there is no derivation left.
        let refused = file
            .provider_token_with("bifrost", &env(&[("PROVIDER_BIFROST_TOKEN", "unused")]))
            .expect_err("no source")
            .to_string();
        assert!(refused.contains("bifrost"), "{refused}");
        assert!(
            refused.contains("env") && refused.contains("file"),
            "{refused}"
        );
    }

    #[test]
    fn a_token_asked_of_a_provider_nobody_defined_says_so() {
        let refused = config("[provider.bifrost]\napi_type = \"openai_chat\"\n")
            .provider_token_with("nope", &env(&[]))
            .expect_err("an unknown provider")
            .to_string();
        assert!(
            refused.contains("nope") && refused.contains("bifrost"),
            "{refused}"
        );
    }

    #[test]
    fn the_http_wire_is_off_until_something_says_where_it_listens() {
        assert!(config("").a2a_with(&env(&[])).expect("no wire").is_none());
        let wire = config("")
            .a2a_with(&env(&[("TSUKUYOMI_A2A_LISTEN", "127.0.0.1:7420")]))
            .expect("a loopback wire")
            .expect("it is on");
        assert_eq!(wire.url, "http://127.0.0.1:7420");
        assert!(wire.token.is_none());
    }

    #[test]
    fn a_wire_on_the_network_without_a_token_is_refused() {
        let refused = config("[a2a]\nlisten = \"0.0.0.0:7420\"\n")
            .a2a_with(&env(&[]))
            .expect_err("an open wire on the network")
            .to_string();
        assert!(refused.contains("0.0.0.0:7420"), "{refused}");

        let wire = config("[a2a]\nlisten = \"0.0.0.0:7420\"\nenv = \"A2A_TOKEN\"\n")
            .a2a_with(&env(&[("A2A_TOKEN", "t0ken")]))
            .expect("a wire with a token")
            .expect("it is on");
        assert_eq!(wire.token.as_deref(), Some("t0ken"));
        assert!(
            !format!("{wire:?}").contains("t0ken"),
            "Debug never prints it"
        );
    }

    #[test]
    fn the_webhook_endpoint_is_off_until_its_section_is_there() {
        // No section: off — and the old `TSUKUYOMI_WEBHOOK_LISTEN` override no longer
        // turns it on, because /wake has no listen of its own to override.
        assert!(
            config("[a2a]\nlisten = \"127.0.0.1:7420\"\n")
                .webhook_with(&env(&[("TSUKUYOMI_WEBHOOK_LISTEN", "127.0.0.1:7421")]))
                .expect("no endpoint")
                .is_none()
        );
        // The section there, on a loopback [a2a] listener, with no token named: the
        // open loopback endpoint it always was.
        let endpoint = config("[a2a]\nlisten = \"127.0.0.1:7420\"\n[webhook]\n")
            .webhook_with(&env(&[]))
            .expect("a loopback endpoint")
            .expect("it is on");
        assert!(endpoint.token.is_none());
        // The section there but no listener to share: refused, not quietly off.
        let refused = config("[webhook]\n")
            .webhook_with(&env(&[]))
            .expect_err("a wake endpoint with nothing to share")
            .to_string();
        assert!(refused.contains("[a2a]"), "{refused}");
    }

    #[test]
    fn a_webhook_on_the_network_without_a_token_is_refused() {
        let on_the_network = "[a2a]\nlisten = \"0.0.0.0:7420\"\nenv = \"A2A_TOKEN\"\n";
        let refused = config(&format!("{on_the_network}[webhook]\n"))
            .webhook_with(&env(&[("A2A_TOKEN", "a2a-t0ken")]))
            .expect_err("an open wake endpoint on the network")
            .to_string();
        assert!(refused.contains("0.0.0.0:7420"), "{refused}");

        let endpoint = config(&format!("{on_the_network}[webhook]\nenv = \"WEBHOOK_TOKEN\"\n"))
            .webhook_with(&env(&[
                ("A2A_TOKEN", "a2a-t0ken"),
                ("WEBHOOK_TOKEN", "t0ken"),
            ]))
            .expect("an endpoint with a token")
            .expect("it is on");
        assert_eq!(endpoint.token.as_deref(), Some("t0ken"));
        assert!(!format!("{endpoint:?}").contains("t0ken"), "Debug never prints it");
    }

    #[test]
    fn the_tool_sockets_are_named_by_the_environment_or_the_file_or_are_the_servers_default() {
        let default = PathBuf::from("/run/user/1/tsukuyomi-tools.sock");
        assert_eq!(
            config("")
                .tool_hosts_with(&env(&[]), default.clone())
                .expect("the default"),
            [ToolEndpoint {
                endpoint: tsukuyomi_toolhost::Endpoint::Unix(default.clone()),
                named: false,
                name: None,
            }]
        );
        let file = config("[tools]\nsocket = \"/srv/tools.sock\"\n");
        assert_eq!(
            file.tool_hosts_with(&env(&[]), default.clone())
                .expect("one host")[0]
                .endpoint,
            tsukuyomi_toolhost::Endpoint::Unix(PathBuf::from("/srv/tools.sock"))
        );
        let exported = file
            .tool_hosts_with(&env(&[("TSUKUYOMI_TOOLS", "/x.sock:/y.sock")]), default)
            .expect("the environment wins");
        let paths: Vec<&Path> = exported
            .iter()
            .map(|host| match &host.endpoint {
                tsukuyomi_toolhost::Endpoint::Unix(path) => path.as_path(),
                other => panic!("a socket was expected, got {other}"),
            })
            .collect();
        assert_eq!(paths, [Path::new("/x.sock"), Path::new("/y.sock")]);
        assert!(exported.iter().all(|host| host.named));
    }

    #[test]
    fn several_tool_hosts_are_a_table_each_and_socket_or_hosts_is_one_or_the_other() {
        let hosts = config(
            "[[tools.hosts]]\nsocket = \"/a.sock\"\nname = \"alpha\"\n\n[[tools.hosts]]\nsocket = \"/b.sock\"\n",
        );
        assert_eq!(
            hosts
                .tool_hosts_with(&env(&[]), PathBuf::from("/default.sock"))
                .expect("two hosts"),
            [
                ToolEndpoint {
                    endpoint: tsukuyomi_toolhost::Endpoint::Unix(PathBuf::from("/a.sock")),
                    named: true,
                    name: Some("alpha".to_string()),
                },
                ToolEndpoint {
                    endpoint: tsukuyomi_toolhost::Endpoint::Unix(PathBuf::from("/b.sock")),
                    named: true,
                    name: None,
                },
            ]
        );
        let both =
            config("[tools]\nsocket = \"/a.sock\"\n\n[[tools.hosts]]\nsocket = \"/b.sock\"\n");
        let error = both
            .tool_hosts_with(&env(&[]), PathBuf::from("/default.sock"))
            .expect_err("two ways to say it");
        assert!(
            error.to_string().contains("both a single host and hosts"),
            "{error}"
        );
    }

    #[test]
    fn a_tool_host_may_be_a_websocket_url_with_its_tls_paths() {
        let file = config(
            "[tools]\nurl = \"wss://kikuri.example:7430\"\n\n[tools.tls]\nca_file = \"/ca.pem\"\ncert_file = \"/bot.pem\"\nkey_file = \"/bot.key\"\n",
        );
        let hosts = file
            .tool_hosts_with(&env(&[]), PathBuf::from("/default.sock"))
            .expect("one websocket host");
        assert_eq!(
            hosts,
            [ToolEndpoint {
                endpoint: tsukuyomi_toolhost::Endpoint::WebSocket {
                    url: "wss://kikuri.example:7430".to_string(),
                    tls: tsukuyomi_toolhost::ClientTls {
                        ca_file: Some(PathBuf::from("/ca.pem")),
                        cert_file: Some(PathBuf::from("/bot.pem")),
                        key_file: Some(PathBuf::from("/bot.key")),
                    },
                },
                named: true,
                name: None,
            }]
        );
        // A scheme in the environment value is URLs, comma-separated; sockets keep
        // their colon list.
        let exported = file
            .tool_hosts_with(
                &env(&[("TSUKUYOMI_TOOLS", "wss://a.example, ws://127.0.0.1:9")]),
                PathBuf::from("/default.sock"),
            )
            .expect("two urls");
        assert_eq!(exported.len(), 2);
        // A host's own table carries its TLS, too.
        let per_host = config(
            "[[tools.hosts]]\nurl = \"wss://a.example\"\nname = \"a\"\n\n[tools.hosts.tls]\nca_file = \"/a-ca.pem\"\n",
        );
        let hosts = per_host
            .tool_hosts_with(&env(&[]), PathBuf::from("/default.sock"))
            .expect("one host with its own tls");
        assert_eq!(
            hosts[0].endpoint,
            tsukuyomi_toolhost::Endpoint::WebSocket {
                url: "wss://a.example".to_string(),
                tls: tsukuyomi_toolhost::ClientTls {
                    ca_file: Some(PathBuf::from("/a-ca.pem")),
                    ..tsukuyomi_toolhost::ClientTls::default()
                },
            }
        );
        // A certificate without its key is refused rather than half-applied.
        let half = config(
            "[tools]\nurl = \"wss://kikuri.example\"\n\n[tools.tls]\ncert_file = \"/bot.pem\"\n",
        );
        let error = half
            .tool_hosts_with(&env(&[]), PathBuf::from("/default.sock"))
            .expect_err("a certificate without a key");
        assert!(error.to_string().contains("key_file"), "{error}");
    }

    #[test]
    fn a2a_peers_resolve_their_tokens_and_timeouts_by_name() {
        let configured = config(
            "[a2a.peers.kikuri]\nurl = \"http://100.95.2.77:8790/\"\nenv = \"KIKURI_TOKEN\"\ntimeout = \"45s\"\n\n[a2a.peers.open]\nurl = \"http://127.0.0.1:9000\"\n",
        );
        let peers = configured
            .a2a_peers_with(&env(&[("KIKURI_TOKEN", "a secret")]))
            .expect("the peers");
        assert_eq!(peers.len(), 2);
        let kikuri = peers.iter().find(|peer| peer.name == "kikuri").expect("kikuri");
        assert_eq!(kikuri.url, "http://100.95.2.77:8790/");
        assert_eq!(kikuri.timeout, std::time::Duration::from_secs(45));
        // The value reached the peer, never its Debug output.
        assert_eq!(kikuri.token.as_deref(), Some("a secret"));
        assert!(!format!("{kikuri:?}").contains("a secret"), "{:?}", kikuri);
        let open = peers.iter().find(|peer| peer.name == "open").expect("open");
        assert_eq!(open.token, None);
        assert_eq!(open.timeout, std::time::Duration::from_secs(30));
        // Nothing configured is no peers, not an error.
        assert!(config("").a2a_peers_with(&env(&[])).expect("none").is_empty());
    }

    #[test]
    fn a2a_peers_refuse_a_missing_url_both_token_places_and_a_zero_timeout() {
        let no_url = config("[a2a.peers.kikuri]\nenv = \"KIKURI_TOKEN\"\n");
        let error = no_url.a2a_peers_with(&env(&[])).expect_err("no url");
        assert!(error.to_string().contains("[a2a.peers.kikuri]"), "{error}");
        assert!(error.to_string().contains("no `url`"), "{error}");

        let both = config(
            "[a2a.peers.kikuri]\nurl = \"http://127.0.0.1:9000\"\nenv = \"KIKURI_TOKEN\"\nfile = \"/run/secrets/kikuri.token\"\n",
        );
        let error = both.a2a_peers_with(&env(&[])).expect_err("both places");
        assert!(error.to_string().contains("both the variable"), "{error}");

        let zero = config(
            "[a2a.peers.kikuri]\nurl = \"http://127.0.0.1:9000\"\ntimeout = \"0s\"\n",
        );
        let error = zero.a2a_peers_with(&env(&[])).expect_err("zero timeout");
        assert!(error.to_string().contains("longer than zero"), "{error}");
    }

    #[test]
    fn discord_is_on_when_its_section_is_and_needs_its_token() {
        assert!(config("").discord_with(&env(&[])).expect("off").is_none());
        let on = config("[discord]\nenv = \"DISCORD_TOKEN\"\n");
        assert_eq!(
            on.discord_with(&env(&[("DISCORD_TOKEN", "abc")]))
                .expect("a token")
                .as_deref(),
            Some("abc")
        );
        let refused = on
            .discord_with(&env(&[]))
            .expect_err("no token")
            .to_string();
        assert!(refused.contains("DISCORD_TOKEN"), "{refused}");
        assert!(config("[discord]\n").discord_with(&env(&[])).is_err());
    }

    #[test]
    fn an_exported_variable_wins_over_the_file_and_the_file_over_the_default() {
        let file = config("[store]\nurl = \"http://file:8000\"\nnamespace = \"from-file\"\n");
        // Nothing exported: the file answers where it can, the default elsewhere.
        let resolved = file
            .store_with(&env(&[("SURREALDB_AUTH", "root:root")]))
            .expect("a credential is enough");
        assert_eq!(resolved.url, "http://file:8000");
        assert_eq!(resolved.namespace, "from-file");
        assert_eq!(resolved.database, DEFAULT_DATABASE);

        // An export wins, even over a file that says something else.
        let resolved = file
            .store_with(&env(&[
                ("SURREALDB_AUTH", "root:root"),
                ("SURREAL_URL", "http://env:8000"),
                ("SURREAL_NS", "from-env"),
            ]))
            .expect("a credential is enough");
        assert_eq!(resolved.url, "http://env:8000");
        assert_eq!(resolved.namespace, "from-env");
    }

    #[test]
    fn a_credential_is_only_ever_read_from_the_environment() {
        let file = config("[store]\nurl = \"http://file:8000\"\n");
        let refused = file
            .store_with(&env(&[]))
            .expect_err("a file cannot carry the credential");
        assert!(refused.to_string().contains("SURREALDB_AUTH"), "{refused}");
    }

    #[test]
    fn a_key_the_file_does_not_know_is_refused_rather_than_ignored() {
        assert!(toml::from_str::<Config>("[store]\nnaemspace = \"typo\"\n").is_err());
    }

    #[test]
    fn the_embedding_model_rides_on_an_openai_compatible_provider() {
        let tei = config(
            "[provider.tei]\nendpoint = \"http://127.0.0.1:8080/v1\"\napi_type = \"openai_chat\"\nenv = \"TEI_TOKEN\"\n\
             [embedding]\nprovider = \"tei\"\nmodel = \"Qwen/Qwen3-Embedding-0.6B\"\n",
        );
        let model = tei.embedding().unwrap().expect("configured");
        assert_eq!(model.endpoint, Some("http://127.0.0.1:8080/v1"));
        assert_eq!(model.model, "Qwen/Qwen3-Embedding-0.6B");
        assert_eq!(model.dimensions, None);
        assert!(config("").embedding().unwrap().is_none());
        let missing = config("[embedding]\nprovider = \"x\"\nmodel = \"m\"\n");
        assert!(
            missing
                .embedding()
                .unwrap_err()
                .to_string()
                .contains("no `[provider.x]`")
        );
        let anthropic = config(
            "[provider.a]\napi_type = \"anthropic_messages\"\nenv = \"A\"\n\
             [embedding]\nprovider = \"a\"\nmodel = \"m\"\n",
        );
        assert!(
            anthropic
                .embedding()
                .unwrap_err()
                .to_string()
                .contains("openai_chat")
        );
    }

    #[test]
    fn a_profile_names_its_reasoning_effort_or_leaves_the_endpoint_to_choose() {
        let file = |effort: &str| {
            format!(
                "[provider.p]\napi_type = \"openai_chat\"\nenv = \"T\"\n\
                 [profiles.main]\nprovider = \"p\"\nmodel = \"m\"\n{effort}"
            )
        };
        let high = config(&file("reasoning_effort = \"high\"\n"));
        assert_eq!(
            high.profile().unwrap().unwrap().reasoning_effort,
            Some(ReasoningEffort::High)
        );
        assert_eq!(
            ReasoningEffort::Off.reasoning(),
            rig_core::completion::Reasoning::Off
        );
        assert_eq!(
            config(&file(""))
                .profile()
                .unwrap()
                .unwrap()
                .reasoning_effort,
            None
        );
        assert!(toml::from_str::<Config>(&file("reasoning_effort = \"loud\"\n")).is_err());
    }

    #[test]
    fn a_judge_is_off_main_or_a_profile_and_its_threshold_is_a_probability() {
        let file = |judge: &str| {
            format!(
                "[provider.p]\napi_type = \"openai_chat\"\nenv = \"T\"\n\
                 [profiles.main]\nprovider = \"p\"\nmodel = \"m\"\n\
                 [profiles.small]\nprovider = \"p\"\nmodel = \"s\"\n{judge}"
            )
        };
        assert_eq!(config(&file("")).judge().unwrap(), JudgeSetting::Off);
        assert_eq!(
            config(&file("[judge]\nmodel = \"off\"\n")).judge().unwrap(),
            JudgeSetting::Off
        );
        assert_eq!(
            config(&file("[judge]\nmodel = \"main\"\n"))
                .judge()
                .unwrap(),
            JudgeSetting::Main { threshold: 0.5 }
        );
        let small = config(&file("[judge]\nmodel = \"small\"\nthreshold = 0.7\n"));
        match small.judge().unwrap() {
            JudgeSetting::Profile { profile, threshold } => {
                assert_eq!(profile.model, "s");
                assert_eq!(threshold, 0.7);
            }
            other => panic!("expected the small profile, got {other:?}"),
        }
        assert!(
            config(&file("[judge]\nmodel = \"nobody\"\n"))
                .judge()
                .is_err()
        );
        assert!(
            config(&file("[judge]\nmodel = \"main\"\nthreshold = 1.5\n"))
                .judge()
                .is_err()
        );
    }

    #[test]
    fn a_profile_kind_is_named_or_implied_by_its_wire_and_mismatches_are_refused() {
        let file = |provider_type: &str, kind: Option<&str>| {
            let kind_line = kind.map_or_else(String::new, |kind| format!("kind = \"{kind}\"\n"));
            config(&format!(
                "[provider.p]\napi_type = \"{provider_type}\"\nenv = \"T\"\n\
                 [profiles.main]\nprovider = \"p\"\nmodel = \"m\"\n{kind_line}"
            ))
        };
        // Unset: the wire decides.
        assert_eq!(
            file("typesafe_system_one", None).profile().unwrap().unwrap().kind,
            ProfileKind::Decisions
        );
        assert_eq!(
            file("openai_decisions", None).profile().unwrap().unwrap().kind,
            ProfileKind::Decisions
        );
        assert_eq!(
            file("openai_chat", None).profile().unwrap().unwrap().kind,
            ProfileKind::Language
        );
        assert_eq!(
            file("dummy", None).profile().unwrap().unwrap().kind,
            ProfileKind::Language
        );
        // Named, agreeing with the wire: kept.
        assert_eq!(
            file("typesafe_system_one", Some("decisions"))
                .profile()
                .unwrap()
                .unwrap()
                .kind,
            ProfileKind::Decisions
        );
        assert_eq!(
            file("openai_chat", Some("language"))
                .profile()
                .unwrap()
                .unwrap()
                .kind,
            ProfileKind::Language
        );
        // Named, contradicting the wire: refused at resolution, for either wire.
        for (provider_type, kind) in [
            ("typesafe_system_one", "language"),
            ("openai_decisions", "language"),
            ("openai_chat", "decisions"),
            ("anthropic_messages", "decisions"),
        ] {
            let refused = file(provider_type, Some(kind))
                .profile()
                .err()
                .unwrap_or_else(|| panic!("`{kind}` over `{provider_type}` should be refused"))
                .to_string();
            assert!(refused.contains("kind"), "{refused}");
            assert!(refused.contains(kind), "{refused}");
            assert!(refused.contains(provider_type), "{refused}");
        }
        // An unknown kind is refused by the parse itself.
        assert!(toml::from_str::<Config>(
            "[provider.p]\napi_type = \"openai_chat\"\nenv = \"T\"\n\
             [profiles.main]\nprovider = \"p\"\nmodel = \"m\"\nkind = \"embedding\"\n"
        )
        .is_err());
    }

    #[test]
    fn structured_output_is_off_unless_a_language_profile_says_so() {
        let file = |api_type: &str, structured: Option<bool>| {
            let line = structured.map_or_else(String::new, |on| {
                format!("structured_output = {on}\n")
            });
            config(&format!(
                "[provider.p]\napi_type = \"{api_type}\"\nenv = \"T\"\n\
                 [profiles.main]\nprovider = \"p\"\nmodel = \"m\"\n{line}"
            ))
        };
        assert!(!file("openai_chat", None).profile().unwrap().unwrap().structured_output);
        assert!(!file("openai_chat", Some(false)).profile().unwrap().unwrap().structured_output);
        assert!(file("openai_chat", Some(true)).profile().unwrap().unwrap().structured_output);
        assert!(file("dummy", Some(true)).profile().unwrap().unwrap().structured_output);
        // A decisions profile takes no schema: refused however it is implied.
        for api_type in ["typesafe_system_one", "openai_decisions"] {
            let refused = file(api_type, Some(true))
                .profile()
                .err()
                .unwrap_or_else(|| panic!("`structured_output` over `{api_type}` should be refused"))
                .to_string();
            assert!(refused.contains("structured_output"), "{refused}");
            assert!(refused.contains("decisions"), "{refused}");
        }
    }

    #[test]
    fn memory_recalls_by_default_and_extracts_only_when_named() {
        let file = |memory: &str| {
            format!(
                "[provider.p]\napi_type = \"openai_chat\"\nenv = \"T\"\n\
                 [profiles.main]\nprovider = \"p\"\nmodel = \"m\"\n\
                 [profiles.small]\nprovider = \"p\"\nmodel = \"s\"\n{memory}"
            )
        };
        // With no section at all the bot still reads its memory into each turn.
        let bare = config(&file(""));
        let default = bare.memory().unwrap();
        assert!(default.auto_recall);
        assert_eq!(default.extract, ExtractSetting::Off);

        let plain = config(&file("[memory]\nauto_recall = false\nextract = \"off\"\n"));
        let off = plain.memory().unwrap();
        assert!(!off.auto_recall);
        assert_eq!(off.extract, ExtractSetting::Off);

        assert_eq!(
            config(&file("[memory]\nextract = \"main\"\n"))
                .memory()
                .unwrap()
                .extract,
            ExtractSetting::Main
        );
        match config(&file("[memory]\nextract = \"small\"\n"))
            .memory()
            .unwrap()
            .extract
        {
            ExtractSetting::Profile(profile) => assert_eq!(profile.model, "s"),
            other => panic!("expected the small profile, got {other:?}"),
        }
        assert!(
            config(&file("[memory]\nextract = \"nobody\"\n"))
                .memory()
                .is_err()
        );
    }

    #[test]
    fn dreaming_defaults_to_pots_windows_and_off_keeps_a_kind_forever() {
        use std::time::Duration;
        let bare = config("").dreaming().unwrap();
        assert_eq!(bare.traces, Some(Duration::from_secs(7 * 86_400)));
        assert_eq!(bare.routine_runs, Some(Duration::from_secs(7 * 86_400)));
        assert_eq!(bare.step_payloads, Some(Duration::from_secs(30 * 86_400)));
        assert_eq!(bare.every, Duration::from_secs(3_600));
        assert!(bare.enabled());

        let named = config(
            "[dreaming]\ntraces = \"30d\"\nroutine_runs = \"off\"\nstep_payloads = \"90d\"\nevery = \"15m\"\n",
        )
        .dreaming()
        .unwrap();
        assert_eq!(named.traces, Some(Duration::from_secs(30 * 86_400)));
        assert_eq!(named.routine_runs, None, "off keeps the kind forever");
        assert_eq!(named.step_payloads, Some(Duration::from_secs(90 * 86_400)));
        assert_eq!(named.every, Duration::from_secs(15 * 60));

        let all_off = config(
            "[dreaming]\ntraces = \"off\"\nroutine_runs = \"off\"\nstep_payloads = \"off\"\n",
        )
        .dreaming()
        .unwrap();
        assert!(!all_off.enabled(), "every kind off: no sweep runs");

        // The environment wins over the file, as everywhere else.
        let file = config("[dreaming]\ntraces = \"30d\"\n");
        let won = file
            .dreaming_with(&env(&[("TSUKUYOMI_DREAMING_TRACES", "1d")]))
            .unwrap();
        assert_eq!(won.traces, Some(Duration::from_secs(86_400)));
    }

    #[test]
    fn a_web_url_template_renders_an_id_or_is_refused_or_absent() {
        // Absent is no URLs published — the behaviour before the section.
        assert_eq!(config("").web_url_template().unwrap(), None);
        assert_eq!(config("[web]\n").web_url_template().unwrap(), None);

        let named = config("[web]\nurl_template = \"https://kaguya.example/{id}\"\n");
        assert_eq!(
            named.web_url_template().unwrap().as_deref(),
            Some("https://kaguya.example/{id}")
        );

        // The environment wins over the file, as everywhere else.
        let won = named
            .web_url_template_with(&env(&[(
                "TSUKUYOMI_WEB_URL_TEMPLATE",
                "https://web.example/a/{id}/raw",
            )]))
            .unwrap();
        assert_eq!(won.as_deref(), Some("https://web.example/a/{id}/raw"));

        // No `{id}`, no startup: a template that cannot name the artifact is
        // refused rather than rendered the same for all of them.
        let refused = config("[web]\nurl_template = \"https://kaguya.example/files\"\n");
        let error = refused.web_url_template().unwrap_err().to_string();
        assert!(error.contains("[web].url_template"), "{error}");
        assert!(error.contains("{id}"), "{error}");
        // The same refusal when the environment is the one carrying it.
        assert!(
            config("")
                .web_url_template_with(&env(&[("TSUKUYOMI_WEB_URL_TEMPLATE", "https://x/")]))
                .is_err()
        );
    }

    #[test]
    fn a_zero_dreaming_window_is_refused_rather_than_believed() {
        assert!(config("[dreaming]\ntraces = \"0s\"\n").dreaming().is_err());
        assert!(config("[dreaming]\nevery = \"0s\"\n").dreaming().is_err());
        assert!(
            config("[dreaming]\ntraces = \"a week\"\n")
                .dreaming()
                .is_err()
        );
        // An unknown key never reaches dreaming(): the file itself is refused.
        assert!(toml::from_str::<Config>("[dreaming]\nunknown = \"1d\"\n").is_err());
    }
}
