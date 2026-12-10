//! Non-secret configuration: `tsukuyomi.toml`, and the order it loses in.
//!
//! Three layers, one order: **a real environment variable wins, then the file, then the
//! built-in default.** The file is committed, so nothing in the file may be a secret — the
//! credential is read from the environment and from nowhere else. A credential in a file
//! this repository tracks would be a credential handed to everyone who reads it.
//!
//! The defaults are the schema's home (`tsukuyomi`/`kaguya`), not the store crate's own
//! (`kaguya`/`kaguya`, the pair store pots still runs on): a bot that inherits the wrong
//! default writes into another application's tables, which is the accident `migrate`
//! refuses by name.
//!
//! Why a file at all: the namespace is the project's name, and a name is not a secret. Held
//! in `.env` it is one — an environment value gets redacted, and then the word disappears
//! from every log line and path that contains it. Configuration lives here; only the
//! credential stays in the environment.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use stable_eyre::eyre::{Context, Result, bail};
use tsukuyomi_store::{Auth, DEFAULT_URL, SurrealConfig};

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

/// What the bot is told before a conversation starts, when the file does not say.
pub const DEFAULT_PREAMBLE: &str = "You are a bot that lives in chat channels. Answer what is asked, say what you did, and \
     stay brief.";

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
    preamble: Option<String>,
    /// Which entry of `[profiles]` this bot runs on.
    profile: Option<String>,
}

/// `[provider.<name>]`: one model endpoint. The token is not here — it is
/// `PROVIDER_<NAME>_TOKEN` in the environment, named after the table's own key.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Provider {
    /// Where the endpoint is, such as `https://bifrost.example/v1`.
    endpoint: Option<String>,
    /// What the endpoint speaks. Spelling it out is what lets one client cover an
    /// OpenAI-shaped and an Anthropic-shaped server without guessing from the URL.
    api_type: ApiType,
}

/// `[profiles.<name>]`: a provider and a model, named once so a run can name the profile.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    /// The `[provider.<name>]` it uses.
    provider: String,
    /// The model id as that endpoint spells it.
    model: String,
}

/// The profile a bot runs on, with the endpoint it names resolved: what `run` needs to
/// either construct a client or say precisely why it cannot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved<'a> {
    /// The `[profiles.<name>]` key, so a log line can say which one was chosen.
    pub profile: &'a str,
    /// What the endpoint speaks.
    pub api_type: ApiType,
    /// Where it is, when the provider named one.
    pub endpoint: Option<&'a str>,
    /// The model id as that endpoint spells it.
    pub model: &'a str,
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
    /// No network at all: the offline stub, for a checkout with no endpoint to point at.
    Dummy,
}

/// `[bus]`: where NATS listens.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Bus {
    url: Option<String>,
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

    /// Read one file, whatever its name.
    pub fn from_file(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))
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

    /// What every conversation's prompt opens with.
    pub fn preamble(&self) -> String {
        self.agent
            .preamble
            .clone()
            .unwrap_or_else(|| DEFAULT_PREAMBLE.to_string())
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
        let Some(profile) = self.profiles.get(name) else {
            bail!(
                "no `[profiles.{name}]` in the configuration: {} is/are configured",
                self.profiles.keys().cloned().collect::<Vec<_>>().join(", ")
            );
        };
        let Some(provider) = self.provider.get(&profile.provider) else {
            bail!(
                "profile `{name}` names provider `{}`, which has no `[provider.{}]`",
                profile.provider,
                profile.provider
            );
        };
        Ok(Some(Resolved {
            profile: name,
            api_type: provider.api_type,
            endpoint: provider.endpoint.as_deref(),
            model: profile.model.as_str(),
        }))
    }

    /// The environment variable a provider's token is read from: `PROVIDER_BIFROST_TOKEN`
    /// for `[provider.bifrost]`. The rule is the name, so no file has to repeat it.
    pub fn token_var(provider: &str) -> String {
        let mut name = String::from("PROVIDER_");
        for character in provider.chars() {
            name.push(character.to_ascii_uppercase());
        }
        name.push_str("_TOKEN");
        name
    }

    /// Where the bus is, resolved the same way.
    pub fn bus_url(&self) -> String {
        self.bus_url_with(&|name| std::env::var(name).ok())
    }

    /// The same, with the environment supplied by the caller.
    pub fn bus_url_with(&self, env: &dyn Fn(&str) -> Option<String>) -> String {
        pick(env("NATS_URL"), self.bus.url.as_deref(), DEFAULT_BUS)
    }
}

/// One value: the environment when it says something, else the file, else the default.
fn pick(env: Option<String>, file: Option<&str>, default: &str) -> String {
    env.filter(|value| !value.is_empty())
        .or_else(|| file.map(str::to_string))
        .unwrap_or_else(|| default.to_string())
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
    fn a_token_variable_is_named_after_its_provider() {
        assert_eq!(Config::token_var("bifrost"), "PROVIDER_BIFROST_TOKEN");
        assert_eq!(Config::token_var("my-local"), "PROVIDER_MY-LOCAL_TOKEN");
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
}
