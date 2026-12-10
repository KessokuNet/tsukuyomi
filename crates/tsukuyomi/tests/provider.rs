//! A provider's token, resolved from the one place its configuration names.
//!
//! The real token is a secret, so this test never prints it — not even on failure, which is
//! why the comparison is a `bool` and not `assert_eq!` on the two values. It runs when
//! `PROVIDER_BIFROST_TOKEN` reaches the process (a `.env` beside the checkout counts, since
//! [`tsukuyomi::env::load`] reads it first) and otherwise says so and skips: the same
//! convention `roundtrip.rs` uses for the database credential.

use tsukuyomi::config::Config;

/// A configuration naming the variable the token lives in.
fn written(directory: &std::path::Path) -> std::path::PathBuf {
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
