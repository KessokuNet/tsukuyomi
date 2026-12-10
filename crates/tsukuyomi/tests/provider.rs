//! A provider's token, resolved from the one place its configuration names — and, when the
//! wherewithal is present, one real answer from the model it reaches.
//!
//! The real token is a secret, so neither test prints it — not even on failure, which is why
//! the comparison is a `bool` and not `assert_eq!` on the two values. Each runs when its
//! variables reach the process (a `.env` beside the checkout counts, since
//! [`tsukuyomi::env::load`] reads it first) and otherwise says so and skips: the same
//! convention `roundtrip.rs` uses for the database credential.
//!
//! ```sh
//! PROVIDER_BIFROST_TOKEN=… TSUKUYOMI_TEST_MODEL=<a model then endpoint serves> \
//!   cargo test -p tsukuyomi --test provider
//! ```

use std::path::{Path, PathBuf};

use rig_core::completion::CompletionRequest;
use tsukuyomi::config::Config;
use tsukuyomi::provider::Provider;
use tsukuyomi_core::Model;

/// Where bifrost is, unless `TSUKUYOMI_TEST_ENDPOINT` names another endpoint.
const BIFROST: &str = "https://bifrost.chi1.cappuchino.xyz/v1";

/// A configuration naming the variable the token lives in.
fn written(directory: &Path) -> PathBuf {
    let path = directory.join("tsukuyomi.toml");
    std::fs::write(
        &path,
        "[provider.bifrost]\n\
         endpoint = \"https://bifrost.example/v1\"\n\
         api_type = \"openai_chat\"\n\
         env = \"PROVIDER_BIFROST_TOKEN\"\n",
    )
    .expect("a configuration");
    path
}

/// The same, plus the profile that uses it: what `run` needs to build a client.
fn configured(directory: &Path, endpoint: &str, model: &str) -> PathBuf {
    let path = directory.join("tsukuyomi.toml");
    std::fs::write(
        &path,
        format!(
            "[provider.bifrost]\n\
             endpoint = \"{endpoint}\"\n\
             api_type = \"openai_chat\"\n\
             env = \"PROVIDER_BIFROST_TOKEN\"\n\
             \n\
             [profiles.main]\n\
             provider = \"bifrost\"\n\
             model = \"{model}\"\n"
        ),
    )
    .expect("a configuration");
    path
}

#[test]
fn a_named_variable_resolves_to_the_token_it_holds() {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let Ok(expected) = std::env::var("PROVIDER_BIFROST_TOKEN") else {
        eprintln!("skipping: no PROVIDER_BIFROST_TOKEN in the environment or beside the checkout");
        return;
    };
    let expected = expected.trim();
    assert!(!expected.is_empty(), "the variable is set but empty");

    let directory = tempfile::tempdir().expect("a directory");
    let config = Config::from_file(&written(directory.path())).expect("the configuration parses");
    let token = config.provider_token("bifrost").expect("a token");

    // No `assert_eq!`: a failing comparison would print the secret into the test output.
    assert!(
        token == expected,
        "the token resolved to something other than the variable's value"
    );
}

#[test]
fn a_variable_that_is_not_set_says_where_it_looked_and_nothing_more() {
    let directory = tempfile::tempdir().expect("a directory");
    let config = Config::from_file(&written(directory.path())).expect("the configuration parses");
    // The name of the variable is what a person needs; a value never appears in an error.
    let refused = config
        .provider_token_with("bifrost", &|_| None)
        .expect_err("an unset variable")
        .to_string();
    assert!(refused.contains("PROVIDER_BIFROST_TOKEN"), "{refused}");
}

/// The whole path, against a real endpoint: configuration, profile, token, rig's client, an
/// answer. Skipped unless the token and a model id are both present, because which model an
/// endpoint serves is its own fact and not one this repository can know.
#[tokio::test]
async fn the_configured_model_answers() {
    tsukuyomi::env::load().expect("the .env, when there is one, is readable");
    let (Ok(_), Ok(model)) = (
        std::env::var("PROVIDER_BIFROST_TOKEN"),
        std::env::var("TSUKUYOMI_TEST_MODEL"),
    ) else {
        eprintln!("skipping: needs PROVIDER_BIFROST_TOKEN and TSUKUYOMI_TEST_MODEL");
        return;
    };
    let endpoint = std::env::var("TSUKUYOMI_TEST_ENDPOINT").unwrap_or_else(|_| BIFROST.to_string());

    let directory = tempfile::tempdir().expect("a directory");
    let config = Config::from_file(&configured(directory.path(), &endpoint, &model))
        .expect("the configuration parses");
    let resolved = config
        .profile()
        .expect("the profile resolves")
        .expect("a profile is configured");
    let token = config.provider_token("bifrost").expect("a token");
    let provider = Provider::new(&resolved, token).expect("a client for the endpoint");

    let reply = provider
        .complete(CompletionRequest::new("Say OK, and nothing else."))
        .await
        .expect("the endpoint answers");
    assert!(!reply.content.is_empty(), "the model said nothing");
    assert!(
        reply.usage.total_tokens.unwrap_or(0) > 0,
        "a real call reports what it cost"
    );
}
