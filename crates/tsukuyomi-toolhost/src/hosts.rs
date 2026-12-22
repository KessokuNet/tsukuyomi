//! Several tool hosts behind one catalog.
//!
//! A bot may reach more than one `tsukuyomi-toolserver` — one per machine, say — and the
//! loop still wants one [`ToolHost`]: this merges what they serve into one catalog and
//! sends each call back to the host that served its name.
//!
//! Each host keeps its own connection and its own token beside its socket; nothing here
//! reconnects or authenticates. When more than one host is merged every tool is advertised
//! as `<host>__<tool>`: two hosts each serving `bash` would otherwise be one name for two
//! different machines. A lone host keeps its bare names, so a deployment with one server
//! reads exactly as it did before.
//!
//! The separator is `__`, not `.`, because an MCP tool already spends the one dot a name may
//! carry (`surrealdb.query`): `kikuri.surrealdb.query` is two segments too many for a
//! provider that accepts at most one dot, while `kikuri__surrealdb.query` stays within it.
//! A host name is reduced to the same alphabet for the same reason (`namespace`).

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::Mutex;
use tsukuyomi_core::{Error as CoreError, Result as CoreResult, ToolDef, ToolHost};

/// One host in the merge, and the prefix its tools are advertised under.
pub struct NamedHost {
    /// The prefix, when several hosts are merged: every tool it serves is advertised as
    /// `<name>__<tool>`, with `name` reduced to a tool-name segment. `None` for a lone host,
    /// whose names stay as the host gave them.
    pub name: Option<String>,
    /// The host itself.
    pub host: Arc<dyn ToolHost>,
}

impl NamedHost {
    /// A host advertised under `name` (`None`: bare).
    pub fn new(name: Option<String>, host: Arc<dyn ToolHost>) -> Self {
        Self { name, host }
    }
}

/// A host name as one segment of a tool name: ASCII letters, digits, `_` and `-`; anything
/// else (a dot in a machine's FQDN, say) becomes `_`. The separator between the host and the
/// tool is `__`, so a name with a dot of its own would silently add a segment.
fn namespace(name: &str) -> String {
    name.chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '_' || character == '-' {
                character
            } else {
                '_'
            }
        })
        .collect()
}

/// Where one advertised name goes: which host, and the name that host knows it by.
struct Route {
    host: usize,
    name: String,
}

/// The merged catalog, built once: what is advertised, and where each name goes.
#[derive(Default)]
struct Catalog {
    definitions: Vec<ToolDef>,
    routes: HashMap<String, Route>,
}

/// Several [`ToolHost`]s as one.
pub struct MultiToolHost {
    hosts: Vec<NamedHost>,
    catalog: Mutex<Option<Catalog>>,
}

impl MultiToolHost {
    /// The hosts as one, in the order their catalogs are merged.
    pub fn new(hosts: Vec<NamedHost>) -> Self {
        Self {
            hosts,
            catalog: Mutex::new(None),
        }
    }

    /// Merge every host's catalog once, refusing a name two of them serve.
    async fn ensure(&self) -> CoreResult<()> {
        let mut cached = self.catalog.lock().await;
        if cached.is_some() {
            return Ok(());
        }
        let owner = |host: usize| match &self.hosts[host].name {
            Some(name) => format!("host `{name}`"),
            None => "the host".to_string(),
        };
        let mut catalog = Catalog::default();
        for (index, named) in self.hosts.iter().enumerate() {
            for tool in named.host.definitions().await? {
                let advertised = match &named.name {
                    Some(prefix) => format!("{}__{}", namespace(prefix), tool.name),
                    None => tool.name.clone(),
                };
                if let Some(previous) = catalog.routes.insert(
                    advertised.clone(),
                    Route {
                        host: index,
                        name: tool.name.clone(),
                    },
                ) {
                    return Err(CoreError::Tool(format!(
                        "the tool `{advertised}` is served twice: `{}` by {}, and `{}` by {}; \
                         give one of the hosts another name",
                        previous.name,
                        owner(previous.host),
                        tool.name,
                        owner(index)
                    )));
                }
                catalog.definitions.push(ToolDef {
                    name: advertised,
                    ..tool
                });
            }
        }
        *cached = Some(catalog);
        Ok(())
    }
}

#[async_trait]
impl ToolHost for MultiToolHost {
    async fn definitions(&self) -> CoreResult<Vec<ToolDef>> {
        self.ensure().await?;
        Ok(self
            .catalog
            .lock()
            .await
            .as_ref()
            .expect("the catalog was merged")
            .definitions
            .clone())
    }

    async fn execute(
        &self,
        name: &str,
        arguments: &serde_json::Value,
    ) -> CoreResult<serde_json::Value> {
        self.ensure().await?;
        let (index, real) = {
            let catalog = self.catalog.lock().await;
            let route = catalog
                .as_ref()
                .expect("the catalog was merged")
                .routes
                .get(name)
                .ok_or_else(|| CoreError::Tool(format!("no tool host serves `{name}`")))?;
            (route.host, route.name.clone())
        };
        self.hosts[index].host.execute(&real, arguments).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A host that serves `tools` and records what it is asked to run.
    struct Fake {
        tools: Vec<ToolDef>,
        calls: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    }

    impl Fake {
        fn new(tools: &[&str]) -> (Arc<Self>, Arc<Mutex<Vec<(String, serde_json::Value)>>>) {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let host = Arc::new(Self {
                tools: tools
                    .iter()
                    .map(|name| {
                        ToolDef::new(
                            *name,
                            "does a thing",
                            serde_json::json!({ "type": "object" }),
                        )
                    })
                    .collect(),
                calls: Arc::clone(&calls),
            });
            (host, calls)
        }
    }

    #[async_trait]
    impl ToolHost for Fake {
        async fn definitions(&self) -> CoreResult<Vec<ToolDef>> {
            Ok(self.tools.clone())
        }

        async fn execute(
            &self,
            name: &str,
            arguments: &serde_json::Value,
        ) -> CoreResult<serde_json::Value> {
            self.calls
                .lock()
                .await
                .push((name.to_string(), arguments.clone()));
            Ok(serde_json::json!({ "ran": name }))
        }
    }

    #[tokio::test]
    async fn a_prefixed_catalog_routes_each_name_back_to_the_host_that_served_it() {
        let (first, first_calls) = Fake::new(&["bash"]);
        let (second, second_calls) = Fake::new(&["bash", "read"]);
        let merged = MultiToolHost::new(vec![
            NamedHost::new(Some("kikuri".to_string()), first),
            NamedHost::new(Some("yachiyo".to_string()), second),
        ]);
        let names: Vec<String> = merged
            .definitions()
            .await
            .expect("the catalog")
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        assert_eq!(names, ["kikuri__bash", "yachiyo__bash", "yachiyo__read"]);
        assert!(names.iter().all(|name| name.matches('.').count() <= 1));

        merged
            .execute("yachiyo__read", &serde_json::json!({ "path": "/x" }))
            .await
            .expect("a call");
        assert!(first_calls.lock().await.is_empty());
        assert_eq!(
            *second_calls.lock().await,
            [("read".to_string(), serde_json::json!({ "path": "/x" }))]
        );
    }

    #[tokio::test]
    async fn a_host_prefix_never_adds_a_second_dot_to_an_mcp_tool_name() {
        // A provider accepts at most one dot in a tool name, and `surrealdb.query`
        // already spends it: the host prefix must not bring its own.
        let (host, _) = Fake::new(&["surrealdb.query"]);
        let merged = MultiToolHost::new(vec![NamedHost::new(
            Some("kikuri.tailnet".to_string()),
            host,
        )]);
        let names: Vec<String> = merged
            .definitions()
            .await
            .expect("the catalog")
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        assert_eq!(names, ["kikuri_tailnet__surrealdb.query"]);
        assert_eq!(names[0].matches('.').count(), 1);
    }

    #[tokio::test]
    async fn a_name_two_hosts_serve_is_refused_rather_than_sent_to_one_of_them() {
        let (first, _) = Fake::new(&["bash"]);
        let (second, _) = Fake::new(&["bash"]);
        let merged = MultiToolHost::new(vec![
            NamedHost::new(Some("same".to_string()), first),
            NamedHost::new(Some("same".to_string()), second),
        ]);
        let error = merged.definitions().await.expect_err("two hosts, one name");
        assert!(error.to_string().contains("served twice"), "{error}");
    }
}
