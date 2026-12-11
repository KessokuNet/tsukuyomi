//! Meaning: the model that turns text into vectors, and the sweep that keeps the memory's
//! vectors current.
//!
//! The embedder is rig's client for an OpenAI-compatible `/embeddings` endpoint (TEI,
//! llama.cpp, vLLM, Ollama or a hosted one), named by `[embedding]`. The sweep runs inside
//! the bot, beside the platforms: the database is its backlog
//! ([`tsukuyomi_store::embedding`]), so it has no queue of its own to lose, and a bot that
//! was down, or an endpoint that was, catches up on the next pass. It runs every minute and
//! whenever the memory tools say something was written, so recall can be a little behind
//! the conversation and no more.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, TimeDelta, Utc};
use rig_core::DynModel;
use rig_core::operation::Embedding;
use rig_core::providers::openai::OpenAIConfig;
use tokio::sync::{Notify, watch};
use tsukuyomi_core::{Error, Result};
use tsukuyomi_store::{Memories, Pending};

/// How long a sweep waits for the next when nothing says to look sooner.
const EVERY: Duration = Duration::from_secs(60);
/// How many texts go to the endpoint in one request.
const BATCH: usize = 32;
/// How far back `entry` is looked at again after a pass: a turn's entries are written in its
/// save, which can land after a later sweep has passed their time.
const ENTRY_SLACK: TimeDelta = TimeDelta::minutes(10);
/// Qwen3-Embedding's instruction for a query; a document is embedded as it is.
const QUERY: &str =
    "Instruct: Given a question, retrieve the memories and messages that answer it\nQuery: ";

/// Text into vectors.
#[async_trait]
pub trait Embed: Send + Sync {
    /// The model, as `embedding.model` records it.
    fn model(&self) -> &str;
    /// One vector per text, in order: texts to be found.
    async fn documents(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>>;
    /// The vector a question is searched with.
    async fn query(&self, question: &str) -> Result<Vec<f32>> {
        let mut vectors = self.documents(vec![format!("{QUERY}{question}")]).await?;
        vectors
            .pop()
            .ok_or_else(|| Error::Tool("the embedding endpoint answered no vector".into()))
    }
}

/// rig's client for an OpenAI-compatible `/embeddings` endpoint.
pub struct Embedder {
    model: DynModel<Embedding>,
    name: String,
}

impl Embedder {
    /// `model` at `endpoint`, holding `token`; `dimensions` is sent when given, for a model
    /// that can answer narrower than it is.
    pub fn new(
        endpoint: Option<&str>,
        token: String,
        model: &str,
        dimensions: Option<usize>,
    ) -> Self {
        let mut config = OpenAIConfig::new(token);
        if let Some(endpoint) = endpoint {
            config = config.with_base_url(endpoint);
        }
        Self {
            model: config.client().embedding(model, dimensions).erase(),
            name: model.to_string(),
        }
    }
}

#[async_trait]
impl Embed for Embedder {
    fn model(&self) -> &str {
        &self.name
    }

    #[tracing::instrument(
        name = "embedding.call",
        level = "debug",
        skip(self, texts),
        fields(model = %self.name, texts = texts.len(), chars, dimensions)
    )]
    async fn documents(&self, texts: Vec<String>) -> Result<Vec<Vec<f32>>> {
        let wanted = texts.len();
        let span = tracing::Span::current();
        span.record(
            "chars",
            texts.iter().map(|text| text.chars().count()).sum::<usize>(),
        );
        let response = self
            .model
            .call(texts)
            .await
            .map_err(|error| Error::Tool(format!("the embedding endpoint: {error}")))?;
        if response.embeddings.len() != wanted {
            return Err(Error::Tool(format!(
                "the embedding endpoint answered {} vectors for {wanted} texts",
                response.embeddings.len()
            )));
        }
        if let Some(first) = response.embeddings.first() {
            span.record("dimensions", first.vec.len());
        }
        Ok(response
            .embeddings
            .into_iter()
            .map(|embedding| embedding.vec.into_iter().map(|x| x as f32).collect())
            .collect())
    }
}

/// The sweep: embeds what has no current vector until `stopping` says to stop, looking again
/// every minute and whenever `nudge` is notified.
pub async fn sweep(
    memories: Memories,
    embedder: Arc<dyn Embed>,
    nudge: Arc<Notify>,
    mut stopping: watch::Receiver<bool>,
) {
    let mut since: Option<DateTime<Utc>> = None;
    let mut passes: u64 = 0;
    loop {
        match catch_up(&memories, embedder.as_ref(), since).await {
            Ok((embedded, latest)) => {
                if embedded > 0 {
                    tracing::info!(embedded, "memory vectors brought up to date");
                }
                if let Some(latest) = latest {
                    since = Some(latest - ENTRY_SLACK);
                }
            }
            Err(error) => {
                tracing::warn!(%error, "the embedding sweep stopped short; it tries again")
            }
        }
        // Records deleted since are dropped now and then, not every minute.
        passes += 1;
        if passes % 60 == 1 {
            match memories.prune_vectors().await {
                Ok(0) => {}
                Ok(pruned) => tracing::info!(pruned, "vectors of deleted records dropped"),
                Err(error) => tracing::warn!(%error, "vectors of deleted records not dropped"),
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(EVERY) => {}
            _ = nudge.notified() => {}
            _ = stopping.changed() => return,
        }
        if *stopping.borrow() {
            return;
        }
    }
}

/// One sweep: every table's stale texts, batch by batch, and the entries written at or after
/// `since`. Answers how many were embedded and the newest entry's time.
#[tracing::instrument(
    name = "embedding.sweep",
    level = "debug",
    skip(memories, embedder),
    fields(tables, embedded)
)]
pub async fn catch_up(
    memories: &Memories,
    embedder: &dyn Embed,
    since: Option<DateTime<Utc>>,
) -> Result<(usize, Option<DateTime<Utc>>)> {
    let mut embedded = 0;
    let tables = memories.embedded_tables().await?;
    tracing::Span::current().record("tables", tables.join(" "));
    for table in tables {
        loop {
            let batch = memories.pending(&table, BATCH).await?;
            embedded += keep(memories, embedder, &batch).await?;
            if batch.len() < BATCH {
                break;
            }
        }
    }
    let mut latest = None;
    loop {
        let batch = memories.pending_entries(latest.or(since), BATCH).await?;
        embedded += keep(memories, embedder, &batch).await?;
        if let Some(at) = batch.last().and_then(|pending| pending.at) {
            latest = Some(at);
        }
        if batch.len() < BATCH {
            break;
        }
    }
    tracing::Span::current().record("embedded", embedded);
    Ok((embedded, latest))
}

/// Embed `batch` and keep its vectors.
async fn keep(memories: &Memories, embedder: &dyn Embed, batch: &[Pending]) -> Result<usize> {
    if batch.is_empty() {
        return Ok(0);
    }
    let texts = batch.iter().map(|pending| pending.text.clone()).collect();
    let vectors = embedder.documents(texts).await?;
    memories
        .put_vectors(batch, &vectors, embedder.model())
        .await?;
    Ok(batch.len())
}
