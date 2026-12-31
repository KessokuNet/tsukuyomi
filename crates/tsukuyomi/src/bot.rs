//! The bot, assembled: a model, a store, the tools, and the platforms it is plugged into.
//!
//! One process, one hub, one task per conversation. The pieces the turn needs are shared and
//! stateless ([`Agent`]); every platform reaches them through a [`Wire`] of its own — an A2A
//! session onto the same hub, named after the platform. The terminal is always plugged in;
//! the HTTP endpoint other agents call is when `[a2a]` says where it listens, Discord when
//! `[discord]` names its token, and the webhook wake routes when `[webhook]` is there —
//! served on the `[a2a]` listener, behind their own token.
//!
//! The turn's tools are the host's plus the channel actions — `send`, `react` and `call`
//! ([`Actions`]) — so the agent speaks where it judges it should, and uses each platform's own
//! API for what those do not cover. Beside them, when `[a2a.peers.*]` names any, the `a2a`
//! tool ([`crate::platforms::a2a_client::A2aTools`]) hands a message to another agent and
//! brings its answer back.
//!
//! The model comes from the configured `[profiles.<name>]`. With nothing configured — which
//! is how a checkout starts — that is [`OfflineModel`], the dummy: it answers from the
//! request alone and reads like a model without being one. A profile that names a network
//! `api_type` gets rig's client for it ([`Provider`]); one rig has no client for is refused
//! rather than served by the stub, because an answer from the dummy that looked like an
//! answer from `bifrost` would be a lie in the transcript.
//!
//! The other tools — read, write, edit, bash and the rest — are served by one or more
//! `tsukuyomi-toolserver`s over their sockets ([`SocketToolHost`], merged into one catalog
//! by [`MultiToolHost`]), and every context's calls share the connections at once. A host
//! someone named (`TSUKUYOMI_TOOLS`, `[tools]`) must answer; when none is named and nothing
//! listens at the server's default, the bot runs with the channel actions alone
//! ([`NoTools`] under them) and says so, which is how a checkout starts.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use rig_agent::run::RunSpec;
use serde_json::Value;
use stable_eyre::eyre::{Context, Result, bail, eyre};
use tokio::task::JoinSet;
use tsukuyomi_core::{Error, RunStore, ToolDef, ToolHost};
use tsukuyomi_store::{Memories, SurrealRunStore, TypedRunStore, typed};
use tsukuyomi_toolhost::{Endpoint, Hello, MultiToolHost, NamedHost, SocketToolHost};

use crate::agent::{Agent, WakeHook};
use crate::attach::AttachTools;
use crate::channels::{Debounce, Hub, Inbox};
use crate::clock::{Backend, Poster, Scheduler};
use crate::config::{ApiType, Config, ExtractSetting, JudgeSetting, SchedulerBackend};
use crate::context_tools::ContextTools;
use crate::decision::{ClassifierDecider, Decider, DecisionTools};
use crate::embed::{Embed, Embedder, sweep};
use crate::extract::Extractor;
use crate::form_tools::FormTools;
use crate::judge::Judge;
use crate::memory::MemoryTools;
use crate::offline::OfflineModel;
use crate::platforms::a2a::A2a;
use crate::platforms::delta::{DeltaPlatform, DeltaThread, SOURCE as DELTA_SOURCE};
use crate::platforms::discord::Discord;
use crate::platforms::terminal::Terminal;
use crate::platforms::{Actions, Platform};
use crate::provider::Provider;
use crate::recall::Recall;
use crate::rules::RuleRecall;
use crate::scheduler::NatsTrigger;
use crate::wake_tools::WakeTools;
use crate::wire::Wire;

/// The longest one memory tool waits on the database: a slow query must not hold a turn.
const MEMORY_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// How long a person's name is trusted before the store is asked again: a name
/// changed in the database lands within this, and a busy channel asks about an
/// address once per window rather than once per message.
const NAME_TTL: std::time::Duration = std::time::Duration::from_secs(600);

/// The live tracing filter's reload handle, set when the subscriber is
/// installed in [`run`]. [`reload_config`] swaps the filter through it;
/// `None` until then (offline/tests never install the subscriber).
static TRACING_FILTER: std::sync::OnceLock<
    tracing_subscriber::reload::Handle<tracing_subscriber::EnvFilter, tracing_subscriber::Registry>,
> = std::sync::OnceLock::new();

/// Run the bot until it is interrupted, or until every platform has ended.
///
/// A platform that ends — the terminal when stdin closes, one that failed — leaves the others
/// running; Ctrl-C stops them all, and each renders what it was owed before it returns.
pub async fn run(config: &Config) -> Result<()> {
    let address = config.store().context("the store's address")?;
    // The loop's runs and transcript go to the schema's `conversation`/`run`/`entry` rows, one
    // transaction per save. The older `/sql` store is still what reads and writes `place`, which
    // Delta's invitations live in, until those move onto the typed client too.
    let runs = TypedRunStore::new(
        typed::connect(&address)
            .await
            .map_err(|error| eyre!("the store: {error}"))?,
    );
    // No re-sign-in timer here: `typed::connect` starts one itself (every
    // `typed::REFRESH_INTERVAL`, inside the one-hour token TTL), so every
    // client it builds — this bot's, the schema tools', a test's — is covered
    // by the same loop rather than each caller remembering its own.
    // Traces: the same connection writes episodes (background task) and
    // serves `/trace` reads. `Surreal<Any>` is the SDK's any-engine client
    // `typed::connect` hands back.
    let traces = tsukuyomi_store::Traces::new(runs.client());
    let trace_watchers = Arc::new(crate::tracing::TraceWatchers::new());
    // The subscriber for the whole run, installed once here: fmt
    // (stderr, `RUST_LOG` or `info`, span close lines) plus the trace
    // layer over the same store and the watchers `/trace` connections
    // register on. One bot per process (the clock's invariant), so a
    // single global install is the production shape; a second install
    // attempt is ignored rather than failing the run. Tests never
    // come through here — they scope their own layer with
    // `tracing::subscriber::with_default` (see `crate::tracing`).
    {
        use tracing_subscriber::prelude::*;
        // The filter sits behind a reload handle: it is the one setting a
        // reload signal applies live (see `reload_config`), because the
        // subscriber is already composed around it and `RUST_LOG` is read
        // again at reload time. Everything from the config file keeps the
        // startup values the bot was assembled with.
        let (filter, handle) = tracing_subscriber::reload::Layer::new(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        );
        let _ = TRACING_FILTER.set(handle);
        let fmt_layer = tracing_subscriber::fmt::layer()
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
            .with_writer(std::io::stderr)
            .with_filter(filter);
        let _ = tracing_subscriber::registry()
            .with(fmt_layer)
            .with(crate::tracing::TraceLayer::new(
                traces.clone(),
                Arc::clone(&trace_watchers),
            ))
            .try_init();
    }
    run_bot(config, runs, traces, trace_watchers).await
}

async fn run_bot(
    config: &Config,
    runs: TypedRunStore<surrealdb::engine::any::Any>,
    traces: tsukuyomi_store::Traces,
    trace_watchers: Arc<crate::tracing::TraceWatchers>,
) -> Result<()> {
    let address = config.store().context("the store's address")?;
    let store = Arc::new(SurrealRunStore::new(address));
    // Runtime-created forms (0030): one handle, shared by Discord's form
    // source (what a click opens) and the `form` tool (what creates them).
    // Built before the platforms so Discord gets it folder or no folder.
    let forms = tsukuyomi_store::Forms::new(runs.client());
    // The conversations as the loop keeps them, handed to two readers: the
    // agent that runs a turn in one, and the `read_context` tool that reads
    // another one. One store, so a read sees exactly what a turn saved.
    let run_store: Arc<dyn RunStore> = Arc::new(runs.clone());
    // The timetable, built before the platforms so the webhook endpoint gets
    // the same `Schedule` the clock and routines use below: it only inserts
    // wakes, and the clock is what runs them.
    let schedule = tsukuyomi_store::Schedule::new(store.as_ref().clone());
    let (platforms, wake_hook) = platforms(
        config,
        Arc::clone(&store),
        traces.clone(),
        forms.clone(),
        trace_watchers.clone(),
        schedule.clone(),
    )
    .await?;
    // The bot always has its database, so it always has its memory: the prompt says so, and
    // the tools are there to make that true.
    let prompt = config.prompt()?.with_memory(true);
    let spec = RunSpec::default();
    let memories = Memories::new(store.as_ref().clone(), MEMORY_WAIT);
    // Sends interrupted by a previous process settle as failed-interrupted
    // at startup: named in the outbox, never resent on a guess.
    match memories.settle_interrupted().await {
        Ok(0) => {}
        Ok(settled) => {
            tracing::info!(settled, "interrupted sends were settled at startup");
        }
        Err(error) => {
            tracing::warn!(%error, "interrupted sends could not be settled at startup");
        }
    }
    let sending = crate::platforms::Sending::new(Some(memories.clone()));
    // The tool servers' own tools, kept by name beside the host that
    // serves them: API turns withhold exactly these (see
    // `Agent::with_api_withheld`), everything layered on top is internal.
    let (base_tools, toolserver_names) = tools(config).await?;
    let actions = Arc::new(Actions::with_sending(
        &platforms,
        base_tools,
        sending.clone(),
    ));
    let written = Arc::new(tokio::sync::Notify::new());
    let embedder = embedder(config)?;
    // The bucket store the artifact tools keep files on, over the same typed
    // connection the runs use; the task runner shares it, so a task's carried
    // artifacts render on its wire returns. The `[web]` URL template resolves
    // here, at assembly: a template without `{id}` refuses startup rather than
    // publishing the same useless URL on every artifact answer.
    let artifacts = tsukuyomi_store::Artifacts::new(runs.client());
    let mut tools = MemoryTools::new(memories.clone(), actions)
        .with_artifacts(artifacts.clone())
        .with_artifact_url_template(config.web_url_template()?);
    // One poster for the wakes' answers, chat turns' progress and the
    // `attach` tool's file posts: the same record-before-send path says all
    // three, so a file posted mid-turn is kept in the outbox exactly like a
    // wake's answer. Built here, before the tools, because `attach` holds it
    // from the start; the hub and the clock below share this one.
    let poster = Arc::new(Poster::with_sending(&platforms, sending));
    if let Some(embedder) = &embedder {
        tools = tools.with_embedder(Arc::clone(embedder), Arc::clone(&written));
    }
    // Who computes cron fires. `nats` is the default; a bus that will not
    // connect (or is older than 2.14 for zoned cron) degrades to db_poll
    // with the reason in the log — cron timing must not stop the bot
    // starting, and the rows still say what was intended.
    let backend = config.scheduler_backend()?;
    let trigger: Option<Arc<NatsTrigger>> = match backend {
        SchedulerBackend::Nats => {
            let url = config.bus_url();
            match NatsTrigger::connect(&url).await {
                Ok(trigger) => Some(Arc::new(trigger)),
                Err(error) => {
                    tracing::warn!(%error, url, "the bus cannot schedule cron: falling back to db_poll");
                    None
                }
            }
        }
        SchedulerBackend::DbPoll => None,
    };
    // Effective, not just configured: `nats` that could not connect is
    // db_poll in fact, and the tick must agree with the trigger it has.
    let effective = if trigger.is_some() {
        Backend::Nats
    } else {
        Backend::DbPoll
    };
    tracing::info!(
        configured = backend.name(),
        effective = %effective.name(),
        "cron routines are timed by the scheduler backend"
    );
    // The ingress bus: arrivals are published to JetStream first and the
    // consumer records them before acking (decision 9). It shares the
    // scheduler's backend decision — under `db_poll`, or when the bus will
    // not connect, there is no bus: trusted wires then ask the hub
    // directly (loudly logged below), which is today's in-process shape,
    // never a silent bypass of a bus that claimed to be there. The direct
    // wire records the arrival's ingress row in-process before dispatch
    // and settles it after (`wire.rs`), mirroring the consumer — so a
    // reconnecting platform's backfill cursor holds with or without NATS,
    // and the ask is never a record-less bypass. The consumer itself is
    // spawned once the hub exists (below).
    let bus: Option<Arc<crate::ingress::Bus>> = match backend {
        SchedulerBackend::Nats => {
            let url = config.bus_url();
            // `memories` here is the same store handle the verdicts and the
            // outbox use: one database, the ingress rows beside them.
            match crate::ingress::Bus::connect(&url, memories.clone()).await {
                Ok(bus) => {
                    tracing::info!(
                        url,
                        "arrivals enter through the bus: publish first, record before ack"
                    );
                    Some(Arc::new(bus))
                }
                Err(error) => {
                    tracing::warn!(%error, url, "the bus cannot take arrivals: trusted wires ask the hub directly (in-process ingress)");
                    None
                }
            }
        }
        SchedulerBackend::DbPoll => {
            tracing::info!("db_poll backend: arrivals enter in-process (no bus)");
            None
        }
    };
    // One registry of running commands, shared between the clock that
    // executes them and the job tools that stop them (`job_stop`): a stop
    // must reach the runner actually executing the job.
    let commands = Arc::new(crate::clock::RunningCommands::new());
    let wake_tools =
        WakeTools::new(schedule.clone(), Arc::new(tools)).with_commands(Arc::clone(&commands));
    let wake_tools = match &trigger {
        Some(trigger) => {
            wake_tools.with_trigger(trigger.clone() as Arc<dyn crate::scheduler::CronTrigger>)
        }
        None => wake_tools,
    };
    // Runtime-created forms beside them: the `form` tool over the same
    // store handle Discord opens stored forms through, so a form the agent
    // puts is what the next `form:<name>` click opens.
    let tools = Arc::new(FormTools::new(forms, Arc::new(wake_tools)));
    // Reading another conversation beside them: the `read_context` tool over
    // the same run store the agent saves its turns to, labelled with the
    // name the bot answers to in its prompt.
    let tools = Arc::new(ContextTools::new(
        Arc::clone(&run_store),
        tools,
        prompt.name().unwrap_or("the bot"),
    ));
    // Calling another agent, beside them: the `a2a` tool over `[a2a.peers.*]`.
    // With no peer configured it advertises nothing (see `A2aTools`).
    let tools: Arc<dyn tsukuyomi_core::ToolHost> = Arc::new(
        crate::platforms::a2a_client::A2aTools::new(config.a2a_peers()?, tools),
    );
    // The `decision` tool beside them, when the judge's classifier can
    // answer it — the real decider, over the same profile, token and
    // endpoint the judge is built from below. With no classifier
    // configured ([`decider`]) it is not advertised at all, rather than
    // served by the toy as if it were a model verdict.
    let tools: Arc<dyn tsukuyomi_core::ToolHost> = match decider(config)? {
        Some(decider) => Arc::new(DecisionTools::new(tools).with_decider(decider)),
        None => tools,
    };
    // A kept artifact posted in chat as a file beside them: `attach` over
    // the bucket store and the shared poster above, so a file the model kept
    // with `artifact_put` can ride a message of its own at a place.
    let tools: Arc<dyn tsukuyomi_core::ToolHost> = Arc::new(
        AttachTools::new(tools)
            .with_artifacts(Arc::new(artifacts.clone()) as Arc<dyn crate::attach::ArtifactSource>)
            .with_poster(Arc::clone(&poster) as Arc<dyn crate::attach::PartsPoster>),
    );
    // Tasks beside them: the runner needs the hub, which does not exist
    // until the agent below is built — so it is assembled here with an
    // empty inbox cell and handed the hub once the hub exists (below).
    let task_store = tsukuyomi_store::Tasks::new(store.as_ref().clone());
    // A row still `starting` or `working` here belongs to a previous
    // process (this deployment runs one agent per store). It is not
    // settled failed on the store: once the hub exists below, the runner
    // re-drives it (`resume_working`), its checkpointed run resumes in
    // its own context, and its end settles and wakes its parent through
    // the ordinary path.
    let task_tools = Arc::new(
        crate::tasks::TaskTools::new(
            task_store,
            schedule.clone(),
            tools as Arc<dyn tsukuyomi_core::ToolHost>,
        )
        .with_artifacts(artifacts),
    );
    let tools: Arc<dyn tsukuyomi_core::ToolHost> = task_tools.clone();
    // Measured before either is moved into the agent: the prompt it will render
    // and the definitions it will advertise, which is what every request pays for
    // before the conversation starts.
    let prefix = prefix_tokens(&prompt, &tools.definitions().await?);
    let model = model(config)?;
    let mut agent = Agent::new(Arc::clone(&model), tools, run_store, spec)
        .await
        .map_err(|error| eyre!("the agent cannot start: {error}"))?
        .with_prompt(prompt)
        .with_api_withheld(toolserver_names);
    if let Some(budget) = budget(config, prefix)? {
        agent = agent.with_budget(budget);
    }
    if let Some(resolved) = config.profile()? {
        if resolved.structured_output {
            tracing::info!(
                profile = resolved.profile,
                model = resolved.model,
                "the profile keeps a native structured-output constraint"
            );
        }
        agent = agent.with_structured_output(resolved.structured_output);
    }
    if let Some(judge) = judge(config, &model)? {
        agent = agent.with_judge(judge).with_verdicts(memories.clone());
    }
    // Discord's typing sign for a woken overheard batch, built by the
    // platform above (before the agent, in `platforms`) and handed over
    // here, before the agent moves into the hub. No Discord configured:
    // no hook, and terminal/a2a-only deployments show nothing, as before.
    if let Some(wake_hook) = wake_hook {
        agent = agent.with_wake_hook(wake_hook);
    }
    // Standing rules live in the store (`rule`, 0026) and are RAG'd into each
    // turn's prompt from there, so an amendment is the next turn's behavior,
    // with no redeploy.
    tracing::info!("each turn RAGs the standing rules from the store");
    agent = agent.with_rule_recall(RuleRecall::new(memories.clone()));
    // A reconnecting platform (Discord) resumes from where the stored
    // arrivals end, so the bot can always say that — judge or no judge.
    agent = agent.with_arrivals(memories.clone());
    let memory = config.memory()?;
    if memory.auto_recall {
        tracing::info!(
            meaning = embedder.is_some(),
            "each turn is given what the store says bears on it"
        );
        agent = agent.with_recall(Recall::new(memories.clone(), embedder.clone()));
    }
    let extractor = extractor(config, &model, &memories, &written)?;
    // The poster built beside the tools above: the same record-before-send
    // path says a step said mid-turn, the answer said at its end, and a
    // file `attach` posted along the way.
    let hub = Arc::new(
        Hub::new(agent)
            .with_debounce(Debounce::CHAT)
            .with_progress(Arc::clone(&poster) as Arc<dyn crate::channels::ProgressPoster>),
    );
    task_tools.set_inbox(Arc::clone(&hub) as Arc<dyn Inbox>);
    // The hub exists and the platforms are not spawned yet: re-drive what
    // a previous process left working, before anything new arrives.
    task_tools.resume_working().await;

    // The model brief-carrying routine firings run their tasks on: the
    // configured profile's `provider/model`, or the offline dummy's name
    // when no profile is configured (a checkout without a model). Every
    // other profile resolves the same way (0027), so a routine naming
    // one runs its task on that profile's model instead.
    let task_model = match config.profile()? {
        Some(resolved) => format!("{}/{}", resolved.provider, resolved.model),
        None => "offline".to_string(),
    };
    let profile_models = config.profile_models();
    // Placeless brief routines start ephemeral sessions through the same
    // hub as every other arrival: a fresh context per firing, the same
    // agent and tools (send included), as the bot.
    let child_starter: Arc<dyn crate::clock::ChildStarter> = Arc::new(
        crate::children::HubChildStarter::new(Arc::clone(&hub) as Arc<dyn Inbox>),
    );
    let (stop, stopping) = tokio::sync::watch::channel(false);
    let clock = Arc::new(
        Scheduler::new(
            schedule,
            Arc::clone(&hub) as Arc<dyn Inbox>,
            Arc::clone(&poster),
            effective,
            trigger.clone(),
        )
        .with_tasks(Arc::clone(&task_tools), &task_model)
        .with_profile_models(profile_models)
        .with_child_starter(child_starter)
        .with_commands(commands),
    );
    let ticking = tokio::spawn({
        let clock = Arc::clone(&clock);
        let stopping = stopping.clone();
        async move { clock.run(stopping).await }
    });
    // The fire consumer runs beside the tick, so a bus outage costs cron
    // fires only. `None` under db_poll: `run_fires` returns at once.
    let firing = tokio::spawn({
        let clock = Arc::clone(&clock);
        let stopping = stopping.clone();
        async move { clock.run_fires(stopping).await }
    });
    // The ingress consumer: one per bot, recording then handing arrivals
    // over per context concurrently. `None` under db_poll or a bus that would
    // not connect: `run` is not spawned, and trusted wires ask directly.
    let consuming = bus.clone().map(|bus| {
        let hub: Arc<dyn Inbox> = Arc::clone(&hub) as Arc<dyn Inbox>;
        let stopping = stopping.clone();
        tokio::spawn(async move { bus.run(hub, stopping).await })
    });
    let sweeping =
        embedder.map(|embedder| tokio::spawn(sweep(memories, embedder, written, stopping.clone())));
    // The extraction pass reads the transcript on its own clock, not on the turn's.
    let extracting = extractor.map(|extractor| {
        tokio::spawn(crate::extract::sweep(
            Arc::new(extractor),
            tsukuyomi_store::Sweep::new(store.as_ref().clone()),
            memory.every,
            stopping.clone(),
        ))
    });
    // The dream sweep prunes the bot's own bookkeeping on the same clock
    // shape: none spawned when `[dreaming]` keeps everything.
    let dreaming = crate::dreaming::Dreaming::new(
        tsukuyomi_store::Dreaming::new(store.as_ref().clone()),
        config.dreaming()?,
    )
    .map(|dreaming| tokio::spawn(crate::dreaming::sweep(dreaming, stopping.clone())));
    // The silent compaction sweep: summary-compacts stale conversations between
    // turns on its own clock (see `crate::compaction`). Spawned unconditionally
    // — the candidate listing is the store's cheap floor query, and a pass that
    // finds nothing costs that listing and no model call.
    let compacting = tokio::spawn(crate::compaction::sweep(
        Arc::clone(&hub),
        runs.clone(),
        stopping.clone(),
    ));
    let mut running = JoinSet::new();
    for platform in platforms {
        let inbox: Arc<dyn Inbox> = Arc::clone(&hub) as Arc<dyn Inbox>;
        let wire = if platform.trusted() {
            let wire = Wire::trusted(inbox, platform.name());
            match &bus {
                Some(bus) => wire
                    .with_bus(Arc::clone(bus))
                    .with_tasks(Arc::clone(&task_tools)),
                None => wire.with_tasks(Arc::clone(&task_tools)),
            }
        } else {
            Wire::open(inbox, platform.name()).with_tasks(Arc::clone(&task_tools))
        };
        let stopping = stopping.clone();
        tracing::info!(platform = platform.name(), "plugged in");
        running.spawn(async move {
            let ended = platform.run(Arc::new(wire), stopping).await;
            (platform.name().to_string(), ended)
        });
    }

    // Reload signals, beside Ctrl-C: SIGWINCH is what a container reload
    // sends (`podman kill --signal=WINCH` from a Quadlet unit's
    // `ExecReload`, forwarded by tini to this process), SIGHUP is the
    // bare-metal/systemd equivalent. Neither stops anything; each asks
    // for the configuration to be re-read (`reload_config`).
    // Tokio spells SIGWINCH `window_change`.
    let mut reload_winch =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::window_change()).ok();
    let mut reload_hup =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                tracing::info!("interrupted: stopping every platform");
                break;
            }
            _ = wait_signal(&mut reload_winch) => {
                tracing::info!("WINCH: reloading the configuration");
                reload_config(config);
            }
            _ = wait_signal(&mut reload_hup) => {
                tracing::info!("HUP: reloading the configuration");
                reload_config(config);
            }
            ended = running.join_next() => match ended {
                None => break,
                Some(ended) => report(ended),
            },
        }
    }
    let _ = stop.send(true);
    if let Some(sweeping) = sweeping {
        let _ = sweeping.await;
    }
    if let Some(extracting) = extracting {
        let _ = extracting.await;
    }
    if let Some(dreaming) = dreaming {
        let _ = dreaming.await;
    }
    // The compaction sweep settles before the hub shuts: a pass in flight is
    // compaction through it, and the hub must outlive it.
    let _ = compacting.await;
    while let Some(ended) = running.join_next().await {
        report(ended);
    }
    // The ingress consumer settles its in-hand arrival before the hub
    // closes: its ask must resolve against a living hub, and its ack must
    // reach the broker. Stop was sent above, so it takes no new arrival,
    // settles the one in hand, then ends — only then does the hub shut.
    if let Some(consuming) = consuming {
        let _ = consuming.await;
    }
    hub.shutdown().await;
    let _ = ticking.await;
    let _ = firing.await;
    Ok(())
}

/// The embedding model `[embedding]` names, or `None`: then recall matches words alone.
fn embedder(config: &Config) -> Result<Option<Arc<dyn Embed>>> {
    let Some(model) = config.embedding()? else {
        tracing::info!("no [embedding] configured: recall matches words, not meaning");
        return Ok(None);
    };
    let token = config.provider_token(model.provider)?;
    tracing::info!(
        model = model.model,
        "recall matches meaning too: memory vectors are kept up to date"
    );
    Ok(Some(Arc::new(Embedder::new(
        model.endpoint,
        token,
        model.model,
        model.dimensions,
    ))))
}

/// The platforms the configuration plugs in, each ready to run.
async fn platforms(
    config: &Config,
    store: Arc<SurrealRunStore>,
    traces: tsukuyomi_store::Traces,
    forms: tsukuyomi_store::Forms,
    trace_watchers: Arc<crate::tracing::TraceWatchers>,
    schedule: tsukuyomi_store::Schedule,
) -> Result<(Vec<Arc<dyn Platform>>, Option<WakeHook>)> {
    let user = std::env::var("USER").unwrap_or_else(|_| "you".to_string());
    let mut platforms: Vec<Arc<dyn Platform>> = vec![Arc::new(Terminal::new(user))];
    // Resolved before the listener below, outside its branch: a `[webhook]` section with
    // no `[a2a]` listener to share is refused there, not silently dropped here.
    let webhook = config.webhook()?;
    if let Some(listener) = config.a2a()? {
        // `/v1` sessions live in the same store the memory tools use, and
        // `/trace` reads the same store's episodes.
        let memories = Memories::new(store.as_ref().clone(), MEMORY_WAIT);
        let source: Arc<dyn crate::platforms::trace::TraceSource> =
            Arc::new(crate::platforms::trace::StoreSource::new(traces));
        let mut a2a = A2a::bind_memories(listener, Some(memories))
            .await?
            .with_traces(source)
            .with_trace_watchers(trace_watchers);
        // `/wake` rides this listener, behind the webhook token — the `[a2a]`
        // bearer above neither guards it nor is accepted by it.
        if let Some(webhook) = webhook {
            a2a = a2a.with_webhook(Arc::new(schedule), webhook.token);
        }
        platforms.push(Arc::new(a2a));
    }
    let mut wake_hook: Option<WakeHook> = None;
    if let Some(token) = config.discord()? {
        let mut discord = Discord::new(token)
            .with_admins(config.admins().to_vec())
            .with_form_source(Arc::new(StoredForms(forms)))
            .with_name_source(Arc::new(StoredNames {
                memories: Memories::new(store.as_ref().clone(), MEMORY_WAIT),
                names: moka::future::Cache::builder()
                    .time_to_live(NAME_TTL)
                    .max_capacity(1024)
                    .build(),
            }));
        if let Some(folder) = config.folder() {
            discord = discord.with_forms(folder.join("forms"));
        }
        // Before the move: the agent (built after the platforms) asks this
        // hook to show typing when its gate wakes an overheard batch.
        wake_hook = Some(discord.wake_typing());
        platforms.push(Arc::new(discord));
    }
    // Delta answers where a `place` row says it may: the rows are how the agent invites
    // itself, so this reads them rather than any configuration.
    let threads: Vec<DeltaThread> = store
        .places("delta")
        .await
        .context("the Delta places")?
        .iter()
        .filter_map(|address| address.strip_prefix("delta:"))
        .map(|thread| DeltaThread::new(thread, DELTA_SOURCE))
        .collect();
    platforms.push(Arc::new(DeltaPlatform::new(store, threads)));
    Ok((platforms, wake_hook))
}

/// The tool servers' tools, or none when no server was asked for and none is listening.
/// The tool servers' merged host and the names it advertises: the names
/// are kept so API turns can withhold exactly the tool servers' tools
/// and pass the bot's internal tools through (see `Agent::with_api_withheld`).
async fn tools(config: &Config) -> Result<(Arc<dyn ToolHost>, Vec<String>)> {
    let hello = Hello {
        bot: Some("tsukuyomi".to_string()),
        cwd: std::env::current_dir()
            .ok()
            .map(|path| path.display().to_string()),
        ..Hello::default()
    };
    // Every socket at once: one host being slow to answer must not delay the others.
    let connected = futures::future::join_all(config.tool_hosts()?.into_iter().map(|server| {
        let hello = hello.clone();
        async move {
            match SocketToolHost::connect(server.endpoint.clone(), hello).await {
                Ok(host) => Ok(Some((server, host))),
                Err(error) if !server.named => {
                    tracing::info!(
                        server = %server.endpoint,
                        %error,
                        "no tool server: running with the channel actions alone"
                    );
                    Ok(None)
                }
                Err(error) => Err(eyre!(error).wrap_err(format!(
                    "the tool server at {} cannot be reached (is `tsukuyomi-toolserver` running?)",
                    server.endpoint
                ))),
            }
        }
    }))
    .await;
    let mut hosts = Vec::new();
    for connected in connected {
        if let Some(host) = connected? {
            hosts.push(host);
        }
    }
    if hosts.is_empty() {
        return Ok((Arc::new(NoTools), Vec::new()));
    }
    // One host keeps its bare names. Several are prefixed by host, because two `bash`es are
    // two different machines and a bare name would quietly pick one.
    let many = hosts.len() > 1;
    let mut claimed: BTreeMap<String, Endpoint> = BTreeMap::new();
    let mut named = Vec::new();
    for (server, host) in hosts {
        let prefix = if many {
            let name = server
                .name
                .clone()
                .or(host.host_name().await)
                .filter(|name| !name.trim().is_empty())
                .ok_or_else(|| {
                    eyre!(
                        "the tool server at {} did not say its name; give it one with \
                         `name = \"…\"` under [[tools.hosts]]",
                        server.endpoint
                    )
                })?;
            if let Some(previous) = claimed.insert(name.clone(), server.endpoint.clone()) {
                bail!(
                    "two tool servers are named `{name}`: {previous} and {}; give one another \
                     name under [[tools.hosts]]",
                    server.endpoint
                );
            }
            tracing::info!(server = %server.endpoint, host = %name, "tool server connected");
            Some(name)
        } else {
            tracing::info!(server = %server.endpoint, "tool server connected");
            None
        };
        named.push(NamedHost::new(prefix, Arc::new(host)));
    }
    let host = MultiToolHost::new(named);
    let names: Vec<String> = host
        .definitions()
        .await
        .map_err(|error| eyre!("the tool servers' tools: {error}"))?
        .into_iter()
        .map(|tool| tool.name)
        .collect();
    tracing::info!(tools = ?names, "tools connected");
    Ok((Arc::new(host), names))
}

/// Say how a platform ended.
fn report(
    ended: std::result::Result<
        (String, std::result::Result<(), crate::platforms::Error>),
        tokio::task::JoinError,
    >,
) {
    match ended {
        Ok((name, Ok(()))) => tracing::info!(platform = name, "ended"),
        Ok((name, Err(error))) => tracing::error!(platform = name, %error, "stopped"),
        Err(error) => tracing::error!(%error, "a platform's task died"),
    }
}

/// The model the configuration names, or the dummy when it names none.
fn model(config: &Config) -> Result<Arc<dyn tsukuyomi_core::Model>> {
    let Some(resolved) = config.profile()? else {
        tracing::info!("no [profiles] configured: answering with the offline dummy model");
        return Ok(Arc::new(OfflineModel));
    };
    if resolved.kind == crate::config::ProfileKind::Decisions {
        bail!(
            "profile `{}` is kind `decisions`: it answers a judge's questions and cannot \
             hold a conversation; name a `language` profile as the bot's model",
            resolved.profile
        );
    }
    match resolved.api_type {
        ApiType::Dummy => {
            tracing::info!(
                profile = resolved.profile,
                "profile names the dummy api_type"
            );
            Ok(Arc::new(OfflineModel))
        }
        _ => {
            let token = config.provider_token(resolved.provider)?;
            let provider = Provider::new(&resolved, token)?;
            tracing::info!(
                model = provider.name(),
                "answering with the configured model"
            );
            Ok(Arc::new(provider))
        }
    }
}

/// Who decides, for a message not addressed to the bot, whether it is worth a turn.
///
/// None is the `off` setting: every message wakes the bot, and the bot itself decides whether to speak.
fn judge(config: &Config, main: &Arc<dyn tsukuyomi_core::Model>) -> Result<Option<Judge>> {
    let judge = match config.judge()? {
        JudgeSetting::Off => return Ok(None),
        JudgeSetting::Main { threshold } => Judge::new(Arc::clone(main), "main", threshold),
        JudgeSetting::Profile { profile, threshold } => {
            let token = config.provider_token(profile.provider)?;
            let name = format!("{}/{}", profile.profile, profile.model);
            match (profile.kind, profile.api_type) {
                (_, ApiType::TypesafeSystemOne) => {
                    Judge::system_one(token, profile.model, profile.endpoint, name, threshold)
                }
                (_, ApiType::OpenaiDecisions) => {
                    Judge::decisions(token, profile.model, profile.endpoint, name, threshold)
                }
                _ => Judge::new(Arc::new(Provider::new(&profile, token)?), name, threshold),
            }
        }
    };
    tracing::info!(
        model = judge.name(),
        threshold = judge.threshold(),
        "a judge decides which unaddressed messages wake the bot"
    );
    Ok(Some(judge))
}

/// Who answers the `decision` tool's questions, from the same configuration
/// the judge is built from ([`judge`]): `[judge]` naming a classifier
/// profile (`typesafe_system_one` or `openai_decisions`) gives a
/// [`ClassifierDecider`] over that profile's provider token (via
/// [`Config::provider_token`], the judge's own resolution — no second
/// credential surface), model and endpoint, named `<profile>/<model>`
/// exactly as the judge is. Anything else — judge `off`, judge `main`, or a
/// language profile judging as a chat model — has no classifier route, and
/// gives `None`: [`run_bot`] then does not advertise the tool at all. A
/// chat judge could be prompted into numbers, but that bespoke
/// related/respond shape is not a typed decider, and inventing one there
/// would serve probability-shaped text as a classifier's verdict; the toy
/// decider stays only where explicitly constructed (tests), never here.
fn decider(config: &Config) -> Result<Option<Arc<dyn Decider>>> {
    let setting = config.judge()?;
    let decider = decider_for(&setting, &|provider| config.provider_token(provider))?;
    match &decider {
        Some(decider) => tracing::info!(
            model = decider.source(),
            "the decision tool answers through the judge's classifier"
        ),
        None => {
            tracing::info!("no classifier judge configured: the decision tool is not advertised")
        }
    }
    Ok(decider)
}

/// [`decider`]'s choice, with the token lookup supplied so the assembly
/// seam can be tested without the process environment (as
/// `Config::provider_token_with` does for the resolution itself).
fn decider_for(
    setting: &JudgeSetting,
    token: &dyn Fn(&str) -> Result<String>,
) -> Result<Option<Arc<dyn Decider>>> {
    let JudgeSetting::Profile { profile, .. } = setting else {
        return Ok(None);
    };
    let name = format!("{}/{}", profile.profile, profile.model);
    Ok(match profile.api_type {
        ApiType::TypesafeSystemOne => Some(Arc::new(ClassifierDecider::system_one(
            token(profile.provider)?,
            profile.model,
            profile.endpoint,
            name,
        ))),
        ApiType::OpenaiDecisions => Some(Arc::new(ClassifierDecider::decisions(
            token(profile.provider)?,
            profile.model,
            profile.endpoint,
            name,
        ))),
        _ => None,
    })
}

/// The pass that reads each answered turn back, when `[memory].extract` names a model.
///
/// `main` is the bot's own; a profile may be a cheaper one, which is what the pass is for.
/// The offline dummy is refused: it cannot answer a schema, so every turn would pay a call
/// to fail one.
fn extractor(
    config: &Config,
    main: &Arc<dyn tsukuyomi_core::Model>,
    memories: &Memories,
    written: &Arc<tokio::sync::Notify>,
) -> Result<Option<Extractor>> {
    let (model, name) = match config.memory()?.extract {
        ExtractSetting::Off => return Ok(None),
        ExtractSetting::Main => {
            if config.profile()?.is_none() {
                bail!(
                    "`[memory].extract = \"main\"` reads each turn back with the bot's own \
                     model, and this bot has none: configure a `[profiles.<name>]`, or name \
                     one here"
                );
            }
            (Arc::clone(main), "main".to_string())
        }
        ExtractSetting::Profile(profile) => {
            let token = config.provider_token(profile.provider)?;
            let name = format!("{}/{}", profile.profile, profile.model);
            let model: Arc<dyn tsukuyomi_core::Model> = Arc::new(Provider::new(&profile, token)?);
            (model, name)
        }
    };
    tracing::info!(
        model = %name,
        "a background sweep reads the transcript back for what the bot did not save"
    );
    Ok(Some(Extractor::new(
        model,
        memories.clone(),
        Some(Arc::clone(written)),
        name,
    )))
}

/// How much room the configured model has, when its profile says.
///
/// The window is the one number compaction cannot work out for itself: how many tokens a model
/// holds is a fact about the endpoint, not about the name it answers to.
///
/// The reserve also counts what every request carries beside the conversation —
/// the system prompt and the tool definitions, measured once at start in the same
/// bytes÷4 currency compaction estimates in. Without that, a small window is spent
/// on the always-on prefix before the first word of history is read, and the
/// trimming that follows cannot recover it.
fn budget(config: &Config, prefix_tokens: u64) -> Result<Option<tsukuyomi_core::ContextBudget>> {
    let Some(resolved) = config.profile()? else {
        return Ok(None);
    };
    Ok(resolved.context_window.map(|window| {
        tracing::info!(
            profile = resolved.profile,
            window,
            prefix_tokens,
            "context window known: the conversation is compacted to fit"
        );
        tsukuyomi_core::ContextBudget::new(window).with_prefix(prefix_tokens)
    }))
}

/// The always-on prefix in tokens: the system prompt as rendered for a
/// conversation like any other, plus every tool definition, at bytes÷4.
///
/// Measured once, at start, from what the process actually advertises; a prompt
/// that cannot be rendered here falls back to estimating the tool definitions
/// alone, and says so. The standing rules are not in this measure — they are
/// amended at runtime, so no start-up number can hold them; below the 32k
/// window floor their own cap bounds them (see `rules`), and above it the
/// floor is the assumption being relied on.
fn prefix_tokens(prompt: &crate::prompt::Prompt, tools: &[ToolDef]) -> u64 {
    let mut bytes = 0u64;
    match prompt.system(None) {
        Ok(text) => bytes += text.len() as u64,
        Err(error) => tracing::warn!(%error, "the prefix estimate covers the tools alone"),
    }
    for tool in tools {
        bytes += (tool.name.len() + tool.description.len()) as u64;
        bytes += serde_json::to_string(&tool.parameters)
            .map(|schema| schema.len() as u64)
            .unwrap_or(0);
    }
    bytes / 4
}

/// Discord's stored-forms source over the store's form rows: the glue
/// between the platform seam (`platforms::FormSource`, modal text by name)
/// and the store handle, keeping the platform itself store-free. A store
/// refusal is the source not answering, said as such; an absent form is
/// `None`, the platform's cue to fall back to the folder file.
struct StoredForms(tsukuyomi_store::Forms);

#[async_trait]
impl crate::platforms::FormSource for StoredForms {
    async fn form(&self, name: &str) -> Result<Option<String>, crate::platforms::Error> {
        self.0
            .get(name)
            .await
            .map(|form| form.map(|form| form.modal))
            .map_err(|error| -> crate::platforms::Error { error.to_string().into() })
    }
}

/// Discord's name source over the store's `person` rows: the glue between
/// the platform seam (`platforms::NameSource`) and the store handle, keeping
/// the platform itself store-free. The answer is kept per address for
/// [`NAME_TTL`], so a chat that says a hundred things asks once; a store
/// refusal is no name, logged, because a message must arrive without one.
struct StoredNames {
    memories: Memories,
    names: moka::future::Cache<String, Option<String>>,
}

#[async_trait]
impl crate::platforms::NameSource for StoredNames {
    async fn name(&self, address: &str) -> Result<Option<String>, crate::platforms::Error> {
        Ok(self
            .names
            .get_with(address.to_string(), async {
                self.memories
                    .person_name(address)
                    .await
                    .unwrap_or_else(|error| {
                        tracing::warn!(%error, address, "a person's name was not read");
                        None
                    })
            })
            .await)
    }
}

/// The webhook endpoint's wake sink over the store's timetable: the glue
/// between the platform seam (`platforms::webhook::WakeSink`) and the same
/// `Schedule` the clock runs pending wakes from, keeping the platform
/// itself store-free. The reason is fixed `webhook`; a store refusal is
/// the sink not answering, said as such.
#[async_trait]
impl crate::platforms::webhook::WakeSink for tsukuyomi_store::Schedule {
    async fn wake(&self, place: &str, text: &str) -> Result<String, crate::platforms::Error> {
        // The inherent `Schedule::wake` — this trait method is only the seam.
        tsukuyomi_store::Schedule::wake(self, place, text, "webhook", None)
            .await
            .map_err(|error| -> crate::platforms::Error { error.to_string().into() })
    }
}

/// Wait for one delivery of `signal`; pending forever when the handler
/// could not be installed, so the `select!` arm simply never fires.
async fn wait_signal(signal: &mut Option<tokio::signal::unix::Signal>) {
    match signal {
        Some(signal) => {
            signal.recv().await;
        }
        None => std::future::pending::<()>().await,
    }
}

/// What a reload attempt came to, against the running configuration.
enum Reload {
    /// The file re-read and parsed; these sections differ in ways that
    /// need a restart (possibly none — then only the tracing filter,
    /// applied by the caller, was refreshed).
    Applied(Vec<&'static str>),
    /// The re-read failed; the running configuration stands untouched.
    Rejected(String),
}

/// Classify a reload attempt: a load error is rejected whole (never a
/// partial apply), a good load is compared section by section against
/// the running config ([`Config::restart_required`]).
fn reload_outcome(current: &Config, fresh: Result<Config>) -> Reload {
    match fresh {
        Err(error) => Reload::Rejected(format!("{error:#}")),
        Ok(fresh) => Reload::Applied(current.restart_required(&fresh)),
    }
}

/// Re-read `.env` and the configuration file, as startup does, and act on
/// what changed (SIGWINCH/SIGHUP; see the loop in `run_bot`).
///
/// On any failure to load, the running configuration is kept exactly as
/// it is — a typo in the file must not wedge a running bot. On success,
/// the one live-applied setting is the tracing filter, re-read from
/// `RUST_LOG` (a variable already in the process environment, or since
/// added to `.env` beside the checkout, which `env::load` picks up for
/// names not already set). Every section of the file itself is captured
/// at startup (prompt, platforms, store identity, embedder, dreaming,
/// …), so a changed section is logged as *restart required* and left
/// for the next start — never half-applied to a bot assembled from the
/// old values.
fn reload_config(current: &Config) {
    let fresh = crate::env::load()
        .map_err(|error| eyre!("the .env beside the checkout cannot be read: {error}"))
        .and_then(|_| Config::load().map_err(|error| eyre!("{error:#}")));
    match reload_outcome(current, fresh) {
        Reload::Rejected(why) => {
            tracing::warn!(
                why,
                "configuration reload refused; keeping the running configuration"
            );
        }
        Reload::Applied(restart) => {
            if let Some(handle) = TRACING_FILTER.get() {
                let filter = tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
                if handle.modify(|live| *live = filter).is_ok() {
                    tracing::info!("tracing filter reloaded from RUST_LOG");
                }
            }
            if restart.is_empty() {
                tracing::info!("configuration reloaded; no file section changed");
            } else {
                tracing::warn!(
                    changed = restart.join(", "),
                    "configuration changed in restart-required sections; restart the bot to apply"
                );
            }
        }
    }
}

/// No tools of a server's: what runs under the channel actions when there is no tool server.
struct NoTools;

#[async_trait]
impl ToolHost for NoTools {
    async fn definitions(&self) -> tsukuyomi_core::Result<Vec<ToolDef>> {
        Ok(Vec::new())
    }

    async fn execute(&self, name: &str, _arguments: &Value) -> tsukuyomi_core::Result<Value> {
        Err(Error::Tool(format!(
            "no tool server is connected, so there is no `{name}`"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reload seam: a file that does not parse is rejected whole and
    /// the running config stands; a file that parses is compared section
    /// by section, and only the changed sections are restart-required.
    /// A partial apply here would run half the bot on one configuration
    /// and half on another.
    #[test]
    fn a_broken_reload_keeps_the_running_config() {
        let running = Config::default();
        let broken: Result<Config> = toml::from_str("[store\nurl = \"ws://127.0.0.1:8000\"\n")
            .map_err(|error| eyre!("{error}"));
        match reload_outcome(&running, broken) {
            Reload::Rejected(why) => assert!(!why.is_empty()),
            Reload::Applied(groups) => panic!("a broken file was applied: {groups:?}"),
        }

        let unchanged: Config = toml::from_str("").expect("the empty file parses");
        match reload_outcome(&running, Ok(unchanged)) {
            Reload::Applied(groups) => assert!(groups.is_empty(), "{groups:?}"),
            Reload::Rejected(why) => panic!("an unchanged file was rejected: {why}"),
        }

        let moved: Config = toml::from_str("[store]\nurl = \"ws://127.0.0.1:9000\"\n")
            .expect("the moved file parses");
        match reload_outcome(&running, Ok(moved)) {
            Reload::Applied(groups) => assert_eq!(groups, ["store"]),
            Reload::Rejected(why) => panic!("a good file was rejected: {why}"),
        }
    }

    /// The assembly seam for the `decision` tool: the judge's classifier
    /// profile (either classifier wire) gives the real decider, named as
    /// the judge is (`<profile>/<model>`); judge off, judge `main`, and a
    /// language-profile (chat) judge give none, so `run_bot` advertises no
    /// `decision` tool rather than the toy wearing a model's clothes. The
    /// token lookup is faked, as in `Config::provider_token_with`'s tests:
    /// which provider it is asked for is part of what is pinned.
    #[test]
    fn the_decider_is_the_judge_classifier_or_none() {
        let config = |text: &str| -> Config { toml::from_str(text).expect("the file parses") };
        let asked: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
        let token = |provider: &str| -> Result<String> {
            asked.lock().unwrap().push(provider.to_string());
            Ok("token".to_string())
        };
        let source_of = |text: &str| -> Option<String> {
            let resolved = config(text);
            let setting = resolved.judge().expect("the judge resolves");
            decider_for(&setting, &token)
                .expect("the decider resolves")
                .map(|decider| decider.source().to_string())
        };
        let classifier = |api_type: &str, model: &str| {
            format!(
                "[provider.p]\napi_type = \"{api_type}\"\nenv = \"T\"\n\
                 [profiles.j]\nprovider = \"p\"\nmodel = \"{model}\"\n\
                 [judge]\nmodel = \"j\"\n"
            )
        };
        // Prod's shape: a System One profile behind an OpenRouter-style
        // route — the decider is that classifier, under the judge's name.
        assert_eq!(
            source_of(&classifier("typesafe_system_one", "jev-1.14")).as_deref(),
            Some("j/jev-1.14")
        );
        assert_eq!(
            source_of(&classifier("openai_decisions", "gpt-decisions")).as_deref(),
            Some("j/gpt-decisions")
        );
        assert_eq!(
            asked.lock().unwrap().as_slice(),
            ["p".to_string(), "p".to_string()]
        );
        // No classifier route: nothing is asked for, and nothing answers.
        assert_eq!(
            source_of(&classifier("openai_chat", "some-chat-model")),
            None
        );
        let main_judge = "[provider.p]\napi_type = \"openai_chat\"\nenv = \"T\"\n\
                        [profiles.main]\nprovider = \"p\"\nmodel = \"m\"\n\
                        [judge]\nmodel = \"main\"\n";
        assert_eq!(source_of(main_judge), None);
        assert_eq!(source_of(""), None);
        assert_eq!(
            asked.lock().unwrap().len(),
            2,
            "no token asked where no classifier"
        );
    }
}
