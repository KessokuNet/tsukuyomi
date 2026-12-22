//! The system prompt: who the bot is, how its words reach people, and which skills it has.
//!
//! Minimal on purpose (docs/prompt.md). It is the cached prefix of every request, so it holds
//! only what stays the same for a conversation, and it says only what no single tool can say
//! for itself. The rest is in skills, which the model reads when the work calls for them.
//!
//! Code gathers the facts (the bot's name, its `AGENTS.md`, the skill catalog, the
//! standing rules from the store) and a Tera
//! template decides how they are said. The template is compiled in (`prompt.md.tera`); a bot
//! folder may hold its own `prompt.md.tera` instead. A section appears only when its fact
//! does, so the prompt never points at something the bot does not have.
//!
//! The bot folder is the bot's own, like the legacy bot folder:
//!
//! ```text
//! <folder>/AGENTS.md         the persona, read again for every turn
//! <folder>/skills/<name>/    the bot's skills, found again for every turn
//! <folder>/prompt.md.tera    the template, when the built-in one will not do
//! ```
//!
//! A skill whose front matter has `metadata: platform: <name>` is listed only in that
//! platform's conversations. tsukuyomi ships a few skills of its own ([`shipped`]), written
//! out at start so `read` can open them, and found after every other scope.
//!
//! Nothing is searched for upward from the working directory: the `AGENTS.md` there is the
//! repository's rules for coding agents, not the bot's persona.
//!
//! A run already in flight keeps the prompt it was checkpointed with; the prompt built here is
//! the one a new run starts from.

use std::path::PathBuf;
use std::sync::Mutex;

/// The most characters of the bot folder's `AGENTS.md` the prompt carries verbatim.
///
/// The persona is always-loaded context, so it is bounded like one: past this, the tail
/// is replaced by a note saying so and where the rest is. A bot that wants more of its
/// persona in context at once raises the limit in config rather than editing code.
pub const DEFAULT_PERSONA_CHARS: usize = 4_000;
/// The most skills the catalog lists, whatever the scopes hold.
///
/// The catalog is always-loaded context. A host with dozens of skills would otherwise
/// spend thousands of tokens before the conversation starts; a bot that needs a longer
/// list raises the limit in config. Skills are listed in discovery order — the bot
/// folder's own first, then any configured skill directories, then the person's,
/// then the shipped — and the cut tail is replaced by one line saying how many
/// were left out.
pub const DEFAULT_MAX_SKILLS: usize = 24;

use tera::{Context, Tera};
use turul_agent_skills::{Scope, ScopeKind, discover, to_prompt};

/// The template every bot has unless its folder holds another.
const BUILT_IN: &str = include_str!("prompt.md.tera");

/// What a bot folder's own template is called.
pub const TEMPLATE: &str = "prompt.md.tera";

/// Builds the system prompt.
#[derive(Debug)]
pub struct Prompt {
    /// What the bot is called, `[agent].name`.
    name: Option<String>,
    folder: Option<PathBuf>,
    /// Where skills are found after the bot folder's own, in order.
    scopes: Vec<Scope>,
    tera: Tera,
    /// Whether the bot has its memory tools, so the prompt may point at them.
    memory: bool,
    /// How much of the persona is carried verbatim, in characters.
    persona_chars: usize,
    /// How many skills the catalog lists at most.
    max_skills: usize,
    /// Where the shipped skills were written out, when this prompt carries them: if
    /// that write-out disappears mid-run (the cache is wiped), it is written again
    /// before the next catalog is built, rather than the shipped skills silently
    /// vanishing until a restart.
    shipped_root: Option<PathBuf>,
    /// The last `AGENTS.md` that could be read, so a file caught mid-save costs a warning
    /// rather than the bot's whole persona.
    last: Mutex<Option<String>>,
}

impl Prompt {
    /// The prompt for the bot called `name`, whose folder is `folder`, with skills also found
    /// in `scopes`. A folder that is not there, a template that does not parse and a template
    /// that does not render are said now, at start, rather than on the first turn.
    pub fn new(
        name: Option<String>,
        folder: Option<PathBuf>,
        scopes: Vec<Scope>,
    ) -> Result<Self, PromptError> {
        let template = match &folder {
            Some(folder) if !folder.is_dir() => return Err(PromptError::Folder(folder.clone())),
            Some(folder) => {
                let path = folder.join(TEMPLATE);
                match std::fs::read_to_string(&path) {
                    Ok(text) => text,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        BUILT_IN.to_string()
                    }
                    Err(error) => return Err(PromptError::Read { path, error }),
                }
            }
            None => BUILT_IN.to_string(),
        };
        let mut tera = Tera::default();
        tera.autoescape_on(Vec::<&str>::new());
        tera.add_raw_template(TEMPLATE, &template)?;
        let prompt = Self {
            name,
            folder,
            scopes,
            tera,
            memory: false,
            persona_chars: DEFAULT_PERSONA_CHARS,
            max_skills: DEFAULT_MAX_SKILLS,
            shipped_root: None,
            last: Mutex::new(None),
        };
        prompt.build(Some("discord"), Some("discord:#0"), true, None, true)?;
        Ok(prompt)
    }

    /// The same prompt for a bot that has `recall`, `remember` and `memory_sql`, or not.
    pub fn with_memory(mut self, memory: bool) -> Self {
        self.memory = memory;
        self
    }

    /// How much of the persona the prompt carries, in characters. Zero carries none of
    /// it verbatim and says where it is instead.
    pub fn with_persona_chars(mut self, chars: usize) -> Self {
        self.persona_chars = chars;
        self
    }

    /// How many skills the catalog lists. Zero lists none, and says so by omission: the
    /// prompt then has no skill section at all.
    pub fn with_max_skills(mut self, count: usize) -> Self {
        self.max_skills = count;
        self
    }

    /// The shipped skills live at `root` (see [`shipped`]): remember it, so a write-out
    /// that disappears mid-run is written again before the next catalog, and make sure
    /// its scope is among `scopes` — last, so a skill of the bot's own, a configured
    /// directory's or its person's by the same name still wins. A caller that already
    /// pushed [`shipped`]'s scope gets no second one.
    pub fn with_shipped_root(mut self, root: PathBuf) -> Self {
        if !self.scopes.iter().any(|scope| scope.root == root) {
            self.scopes.push(Scope {
                kind: ScopeKind::User,
                root: root.clone(),
            });
        }
        self.shipped_root = Some(root);
        self
    }

    /// The system prompt for a conversation on `platform` (the namespace of its context id:
    /// `discord`, `a2a`, …), as it stands now: the persona and the skills as they are on disk.
    pub fn system(&self, platform: Option<&str>) -> Result<String, PromptError> {
        self.build(platform, None, false, None, true)
    }

    /// The system prompt for the conversation `here` (its context id, `discord:#123`, which
    /// is also its address), so the bot knows where its answer goes.
    pub fn conversation(&self, here: &str) -> Result<String, PromptError> {
        self.conversation_with_rules(here, None, true)
    }

    /// The same, with `rules` — the standing-rules block composed for this turn
    /// ([`crate::rules`]) — set into the prompt. The built-in template carries it
    /// last, after the skills; a bot folder's own template may place `{{ rules }}`
    /// where it likes, and one that never mentions it still gets the block,
    /// appended at the end, so an amended rule cannot be silently templated away.
    pub fn conversation_with_rules(
        &self,
        here: &str,
        rules: Option<&str>,
        delegate: bool,
    ) -> Result<String, PromptError> {
        let platform = here.split_once(':').map(|(namespace, _)| namespace);
        self.build(platform, Some(here), false, rules, delegate)
    }

    /// `loud` says each skill that was left out, and why: at start that is worth a warning,
    /// on every turn it would be noise.
    fn build(
        &self,
        platform: Option<&str>,
        here: Option<&str>,
        loud: bool,
        rules: Option<&str>,
        delegate: bool,
    ) -> Result<String, PromptError> {
        let mut context = Context::new();
        context.insert("name", &self.name);
        context.insert("platform", &platform);
        context.insert("here", &here);
        context.insert("delegate", &delegate);
        context.insert("memory", &self.memory);
        context.insert(
            "folder",
            &self
                .folder
                .as_ref()
                .map(|folder| folder.display().to_string()),
        );
        context.insert("persona", &self.persona());
        context.insert("skills", &self.skills(platform, loud));
        context.insert("rules", &rules);
        let rendered = self.tera.render(TEMPLATE, &context)?.trim().to_string();
        // The guarantee, whatever the template: a composed block the render
        // does not carry is appended, at the end of the preamble — still
        // inside the cached prefix, and after everything the template put
        // there, so nothing it said is displaced.
        Ok(match rules {
            Some(block) if !rendered.contains(block) => format!("{rendered}\n\n{block}"),
            _ => rendered,
        })
    }

    /// What the bot is called, when the configuration says.
    pub fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    /// What the bot is responsible for, as the judge is told it: the bot folder's
    /// `responsibilities.md`, or its `AGENTS.md` when there is none, read as they are now.
    pub fn responsibilities(&self) -> String {
        let written = self
            .folder
            .as_ref()
            .and_then(|folder| std::fs::read_to_string(folder.join("responsibilities.md")).ok())
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty());
        written.or_else(|| self.persona()).unwrap_or_default()
    }

    fn persona(&self) -> Option<String> {
        let path = self.folder.as_ref()?.join("AGENTS.md");
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => {
                *last = Some(text.clone());
                text
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                *last = None;
                return None;
            }
            Err(error) => {
                tracing::warn!(
                    path = %path.display(),
                    %error,
                    "AGENTS.md cannot be read; using the last copy that could"
                );
                last.clone()?
            }
        };
        let text = text.trim();
        if text.is_empty() {
            return None;
        }
        Some(self.bound_persona(text, &path))
    }

    /// The persona as the prompt carries it: verbatim up to the limit, then a note
    /// saying what was cut and where the rest is.
    fn bound_persona(&self, text: &str, path: &std::path::Path) -> String {
        if self.persona_chars == 0 {
            return format!(
                "Your persona is in {} (not carried here in full).", path.display()
            );
        }
        if text.chars().count() <= self.persona_chars {
            return text.to_string();
        }
        let kept: String = text.chars().take(self.persona_chars).collect();
        let total = text.chars().count();
        format!(
            "{kept}\n\n[… {cut} more characters of your persona; the whole of it is in {}.]",
            path.display(),
            cut = total - self.persona_chars,
        )
    }

    /// The catalog for a conversation on `platform`: every skill, less those that belong to
    /// another platform.
    fn skills(&self, platform: Option<&str>, loud: bool) -> Option<String> {
        self.ensure_shipped(loud);
        let own = self.folder.iter().map(|folder| Scope {
            kind: ScopeKind::Project,
            root: folder.join("skills"),
        });
        let scopes: Vec<Scope> = own.chain(self.scopes.iter().cloned()).collect();
        let found = discover(&scopes);
        for diagnostic in &found.diagnostics {
            let path = diagnostic.path.display();
            let error = &diagnostic.error;
            if loud {
                tracing::warn!(%path, %error, "a skill is left out");
            } else {
                tracing::debug!(%path, %error, "a skill is left out");
            }
        }
        let here: Vec<_> = found
            .skills
            .into_iter()
            .filter(|skill| {
                let wanted = skill
                    .properties
                    .metadata
                    .get("platform")
                    .map(String::as_str);
                wanted.is_none() || wanted == platform
            })
            .collect();
        // The catalog is always-loaded context, so it is bounded: discovery order is
        // the priority (the bot folder's own skills first), and the tail is named
        // rather than silently dropped, so the model knows there is more to read.
        let total = here.len();
        let listed = self.max_skills.min(total);
        let mut catalog = to_prompt(&here[..listed]);
        if total > listed {
            let note = format!("… and {} more skill(s) not listed", total - listed);
            catalog = Some(match catalog {
                Some(text) => {
                    let text = text.strip_suffix("</available_skills>").unwrap_or(&text);
                    format!("{text}{note}\n</available_skills>")
                }
                None => note,
            });
        }
        catalog
    }

    /// Write the shipped skills out again when their write-out has gone missing since
    /// start: the files are compiled in, so putting them back is always possible, and
    /// a failure to do so is a warning here (loud at start, quiet per turn, like a
    /// skill left out below) rather than a turn lost to it.
    fn ensure_shipped(&self, loud: bool) {
        let Some(root) = &self.shipped_root else {
            return;
        };
        if SHIPPED
            .iter()
            .all(|(name, _)| root.join(name).join("SKILL.md").is_file())
        {
            return;
        }
        let path = root.display();
        match shipped(root) {
            Ok(_) => {}
            Err(error) if loud => {
                tracing::warn!(%path, %error, "the shipped skills cannot be written out again");
            }
            Err(error) => {
                tracing::debug!(%path, %error, "the shipped skills cannot be written out again");
            }
        }
    }
}

/// The directories `[agent].skill_dirs` names, in the order it lists them, as scopes
/// after the bot folder's own and before the person's — so a skill found there beats
/// the shipped one of the same name, and the bot folder's still beats it (the folder's
/// scope is `Project`, these are `User`, and `discover` ranks `Project` first, keeping
/// this order among the rest). A directory that is not there is passed through as it
/// stands: `discover` skips a missing root silently, on this turn and every turn, so
/// one created later is picked up without a restart; a directory that is there but
/// unreadable is `discover`'s own diagnostic to report, not a refusal at start.
pub fn skill_dir_scopes(dirs: &[PathBuf]) -> Vec<Scope> {
    dirs.iter()
        .map(|dir| Scope {
            kind: ScopeKind::User,
            root: dir.clone(),
        })
        .collect()
}

/// The skills a person keeps for every agent they run: `~/.agents/skills`. Not
/// `~/.claude/skills`, which is one coding tool's own.
pub fn user_scopes() -> Vec<Scope> {
    std::env::home_dir()
        .map(|home| Scope {
            kind: ScopeKind::User,
            root: home.join(".agents").join("skills"),
        })
        .into_iter()
        .collect()
}

/// The skills tsukuyomi ships, by name.
const SHIPPED: &[(&str, &str)] = &[
    ("discord", include_str!("../skills/discord/SKILL.md")),
    ("memory", include_str!("../skills/memory/SKILL.md")),
];

/// Write the skills tsukuyomi ships into `root` (each a `<name>/SKILL.md`, replacing what an
/// older version wrote), and the scope that finds them: last, so a skill of the bot's own or
/// its person's by the same name wins.
pub fn shipped(root: &std::path::Path) -> std::io::Result<Scope> {
    for (name, text) in SHIPPED {
        let folder = root.join(name);
        std::fs::create_dir_all(&folder)?;
        std::fs::write(folder.join("SKILL.md"), text)?;
    }
    Ok(Scope {
        kind: ScopeKind::User,
        root: root.to_path_buf(),
    })
}

/// Where [`shipped`] writes by default: `$XDG_CACHE_HOME/tsukuyomi/skills`, else
/// `~/.cache/tsukuyomi/skills`.
pub fn shipped_root() -> Option<PathBuf> {
    Some(crate::cache::root()?.join("skills"))
}

/// Why the prompt cannot be built.
#[derive(Debug, thiserror::Error)]
pub enum PromptError {
    #[error("the bot folder {} is not a folder", .0.display())]
    Folder(PathBuf),
    #[error("reading {}: {error}", path.display())]
    Read {
        path: PathBuf,
        error: std::io::Error,
    },
    #[error("the prompt template: {0}")]
    Template(#[from] tera::Error),
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn the_persona_is_bounded_and_says_where_the_rest_is() {
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join("AGENTS.md"), "x".repeat(10_000)).unwrap();
        let prompt = Prompt::new(None, Some(folder.path().into()), Vec::new())
            .unwrap()
            .with_persona_chars(100);
        let system = prompt.system(None).unwrap();
        assert!(system.contains(&"x".repeat(100)), "{system}");
        assert!(!system.contains(&"x".repeat(101)), "the tail is cut: {system}");
        assert!(system.contains("more characters of your persona"), "{system}");
        assert!(system.contains("AGENTS.md"), "{system}");
    }

    #[test]
    fn the_skill_catalog_is_bounded_and_names_the_tail() {
        let folder = tempfile::tempdir().unwrap();
        for index in 0..5 {
            skill(folder.path(), &format!("s{index}"), &format!("Skill number {index}."));
        }
        let prompt = Prompt::new(None, Some(folder.path().into()), Vec::new())
            .unwrap()
            .with_max_skills(2);
        let system = prompt.system(None).unwrap();
        assert!(system.contains("<name>\ns0\n</name>"), "{system}");
        assert!(system.contains("<name>\ns1\n</name>"), "{system}");
        assert!(!system.contains("<name>\ns2\n</name>"), "the tail is cut: {system}");
        assert!(system.contains("3 more skill(s) not listed"), "{system}");
    }

    fn skill(base: &Path, name: &str, description: &str) {
        skill_at(&base.join("skills"), name, description);
    }

    /// A skill rooted at `root` itself: `root/<name>/SKILL.md`, as a configured skill
    /// directory or a shipped write-out holds them.
    fn skill_at(root: &Path, name: &str, description: &str) {
        let dir = root.join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("SKILL.md"),
            format!("---\nname: {name}\ndescription: {description}\n---\n\nThe body.\n"),
        )
        .unwrap();
    }

    #[test]
    fn delegation_is_off_when_the_turn_withholds_tasks() {
        let prompt = Prompt::new(None, None, Vec::new()).unwrap();
        let enabled = prompt
            .conversation_with_rules("discord:#1", None, true)
            .unwrap();
        assert!(enabled.contains("Delegate by default"), "{enabled}");

        // An API turn withholds `task`: the prompt must not send the model
        // to it, and must send it to the harness's own subagent tool.
        let disabled = prompt
            .conversation_with_rules("openai:c1", None, false)
            .unwrap();
        assert!(
            disabled.contains("The `task` tool is disabled on this surface"),
            "{disabled}"
        );
        assert!(
            disabled.contains("Use the calling harness's tools instead"),
            "{disabled}"
        );
        assert!(disabled.contains("subagent tool"), "{disabled}");
        assert!(!disabled.contains("Delegate by default"), "{disabled}");
    }

    #[test]
    fn without_a_folder_the_prompt_is_how_the_bot_works() {
        let system = Prompt::new(None, None, Vec::new())
            .unwrap()
            .system(None)
            .unwrap();
        assert!(system.starts_with("This is one conversation."), "{system}");
        assert!(
            system.contains("reply with exactly `NO_REPLY` and nothing else"),
            "saying nothing is a word the harness drops, not a post: {system}"
        );
        assert!(
            !system.contains("Skills"),
            "no skills, no skill section: {system}"
        );
    }

    #[test]
    fn the_prompt_names_the_platform_the_conversation_is_on() {
        let prompt = Prompt::new(None, None, Vec::new()).unwrap();
        let system = prompt.system(Some("discord")).unwrap();
        assert!(
            system.starts_with("This is one conversation, on discord."),
            "{system}"
        );
        let here = prompt.conversation("discord:#1577759024173023362").unwrap();
        assert!(
            here.starts_with(
                "This is one conversation, on discord, at discord:#1577759024173023362."
            ),
            "{here}"
        );
        assert!(here.contains("is posted in this conversation"), "{here}");
    }

    #[test]
    fn the_prompt_opens_with_the_name_and_the_persona() {
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join("AGENTS.md"), "\nYou keep the house.\n").unwrap();
        let prompt = Prompt::new(
            Some("Kaguya".into()),
            Some(folder.path().into()),
            Vec::new(),
        )
        .unwrap();
        let system = prompt.system(None).unwrap();
        assert!(
            system.starts_with("You are Kaguya.\n\nYou keep the house.\n\nYour folder is "),
            "{system}"
        );
    }

    #[test]
    fn agents_md_is_read_again_for_every_turn() {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("AGENTS.md");
        std::fs::write(&path, "You are terse.").unwrap();
        let prompt = Prompt::new(None, Some(folder.path().into()), Vec::new()).unwrap();
        assert!(
            prompt
                .system(None)
                .unwrap()
                .starts_with("You are terse.\n\n")
        );

        std::fs::write(&path, "You are thorough.").unwrap();
        assert!(
            prompt
                .system(None)
                .unwrap()
                .starts_with("You are thorough.\n\n")
        );

        std::fs::remove_file(&path).unwrap();
        assert!(prompt.system(None).unwrap().starts_with("Your folder is "));
    }

    #[test]
    fn skills_are_listed_last_and_found_again_for_every_turn() {
        let folder = tempfile::tempdir().unwrap();
        let prompt = Prompt::new(None, Some(folder.path().into()), Vec::new()).unwrap();
        assert!(!prompt.system(None).unwrap().contains("<available_skills>"));

        skill(folder.path(), "memory", "Your memory and database.");
        let system = prompt.system(None).unwrap();
        assert!(system.ends_with("</available_skills>"), "{system}");
        assert!(system.contains("<name>\nmemory\n</name>"), "{system}");
        assert!(system.contains("read its SKILL.md"), "{system}");
    }

    #[test]
    fn the_bots_own_skill_beats_a_users_of_the_same_name() {
        let folder = tempfile::tempdir().unwrap();
        let user = tempfile::tempdir().unwrap();
        skill(folder.path(), "memory", "Kept by the bot.");
        skill(user.path(), "memory", "Kept by the user.");
        skill(user.path(), "notes", "Only the user has this.");
        let scopes = vec![Scope {
            kind: ScopeKind::User,
            root: user.path().join("skills"),
        }];
        let system = Prompt::new(None, Some(folder.path().into()), scopes)
            .unwrap()
            .system(None)
            .unwrap();
        assert!(system.contains("Kept by the bot."), "{system}");
        assert!(!system.contains("Kept by the user."), "{system}");
        assert!(system.contains("Only the user has this."), "{system}");
    }

    #[test]
    fn a_configured_skill_dir_is_listed_and_the_folder_and_it_beat_the_shipped() {
        // The order `Config::prompt` builds: folder, configured dirs, the person's,
        // the shipped last. Proven against same-named skills at every step: `memory`
        // for folder-over-configured, `discord` (which the folder does not have) for
        // configured-over-shipped, and `notes` for configured-over-the-person's.
        let folder = tempfile::tempdir().unwrap();
        let extra = tempfile::tempdir().unwrap();
        let user = tempfile::tempdir().unwrap();
        let shipped_to = tempfile::tempdir().unwrap();
        skill(folder.path(), "memory", "Kept by the bot.");
        skill_at(extra.path(), "memory", "Kept in a configured dir.");
        skill_at(extra.path(), "discord", "The configured discord.");
        skill_at(extra.path(), "notes", "Kept in a configured dir.");
        skill(user.path(), "notes", "Kept by the user.");
        let mut scopes = skill_dir_scopes(&[extra.path().to_path_buf()]);
        scopes.push(Scope {
            kind: ScopeKind::User,
            root: user.path().join("skills"),
        });
        scopes.push(shipped(shipped_to.path()).unwrap());
        let prompt = Prompt::new(None, Some(folder.path().into()), scopes).unwrap();
        let system = prompt.system(Some("discord")).unwrap();
        assert!(system.contains("Kept by the bot."), "{system}");
        assert!(
            system.contains("The configured discord."),
            "a configured dir beats the shipped skill of the same name: {system}"
        );
        assert!(
            system.contains("<name>\nnotes\n</name>")
                && system.contains("Kept in a configured dir."),
            "a skill only an extra dir has is listed, beating the person's: {system}"
        );
        assert!(!system.contains("Kept by the user."), "{system}");
    }

    #[test]
    fn a_missing_configured_skill_dir_is_skipped_not_refused() {
        // `discover` skips a missing root silently; pinning it here so a configured
        // dir that does not exist yet neither stops the bot nor is treated as an
        // error at start.
        let folder = tempfile::tempdir().unwrap();
        skill(folder.path(), "notes", "Only the bot has this.");
        let missing = folder.path().join("nowhere");
        let scopes = skill_dir_scopes(&[missing]);
        let system = Prompt::new(None, Some(folder.path().into()), scopes)
            .unwrap()
            .system(None)
            .unwrap();
        assert!(system.contains("Only the bot has this."), "{system}");
    }

    #[test]
    fn the_shipped_skills_are_written_out_again_when_their_write_out_disappears() {
        // The breakage this pins: the shipped write-out lives in a cache dir, and if
        // it is wiped mid-run the compiled-in skills vanished from the catalog until
        // a restart. The prompt now remembers the shipped root and rewrites it.
        let shipped_to = tempfile::tempdir().unwrap();
        let scopes = vec![shipped(shipped_to.path()).unwrap()];
        let prompt = Prompt::new(None, None, scopes)
            .unwrap()
            .with_shipped_root(shipped_to.path().to_path_buf());
        assert!(
            prompt
                .system(None)
                .unwrap()
                .contains("<name>\nmemory\n</name>")
        );
        std::fs::remove_dir_all(shipped_to.path()).unwrap();
        let system = prompt.system(None).unwrap();
        assert!(
            system.contains("<name>\nmemory\n</name>"),
            "the shipped skill is back in the catalog: {system}"
        );
        assert!(
            shipped_to.path().join("discord").join("SKILL.md").is_file(),
            "and the write-out itself was restored"
        );
    }

    #[test]
    fn the_memory_is_named_only_when_the_bot_has_it() {
        let without = Prompt::new(None, None, Vec::new())
            .unwrap()
            .system(None)
            .unwrap();
        assert!(!without.contains("recall"), "{without}");
        let with = Prompt::new(None, None, Vec::new())
            .unwrap()
            .with_memory(true)
            .system(None)
            .unwrap();
        assert!(
            with.contains("`recall`") && with.contains("`memory_sql`"),
            "{with}"
        );
    }

    #[test]
    fn the_rules_reach_the_prompt_even_when_a_template_never_mentions_them() {
        // The breakage this pins: a rule amended in the store but templated
        // away would silently stop standing, on every turn, with the row
        // still there to look correct in the database.
        let block = "[rules] Standing rules:\n- Always say what you did.";
        let prompt = Prompt::new(None, None, Vec::new()).unwrap();
        let system = prompt
            .conversation_with_rules("discord:#1", Some(block), true)
            .unwrap();
        assert!(system.contains(block), "{system}");
        assert!(
            system.ends_with(block),
            "the built-in template carries the rules last: {system}"
        );

        // A bot folder's own template that ignores `rules` gets the block
        // appended rather than losing it.
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join(TEMPLATE), "{{ name }} says: {{ persona }}")
            .unwrap();
        let custom = Prompt::new(None, Some(folder.path().into()), Vec::new()).unwrap();
        let system = custom
            .conversation_with_rules("discord:#1", Some(block), true)
            .unwrap();
        assert!(system.contains(block), "{system}");
        // And no rules composed is no block appended.
        assert!(!custom.conversation("discord:#1").unwrap().contains("[rules]"));
    }

    #[test]
    fn a_platforms_skill_is_listed_only_on_that_platform() {
        let folder = tempfile::tempdir().unwrap();
        let shipped_to = tempfile::tempdir().unwrap();
        let scopes = vec![shipped(shipped_to.path()).unwrap()];
        let prompt = Prompt::new(None, Some(folder.path().into()), scopes).unwrap();
        let discord = prompt.system(Some("discord")).unwrap();
        assert!(discord.contains("<name>\ndiscord\n</name>"), "{discord}");
        let a2a = prompt.system(Some("a2a")).unwrap();
        assert!(!a2a.contains("<name>\ndiscord\n</name>"), "{a2a}");
        assert!(
            a2a.contains("<name>\nmemory\n</name>"),
            "a skill of no platform is everywhere: {a2a}"
        );
    }

    #[test]
    fn a_folder_may_bring_its_own_template() {
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join("AGENTS.md"), "Be kind.").unwrap();
        std::fs::write(
            folder.path().join(TEMPLATE),
            "{{ name }} says: {{ persona }}{% if skills %} (has skills){% endif %}",
        )
        .unwrap();
        let system = Prompt::new(
            Some("Kaguya".into()),
            Some(folder.path().into()),
            Vec::new(),
        )
        .unwrap()
        .system(None)
        .unwrap();
        assert_eq!(system, "Kaguya says: Be kind.");
    }

    #[test]
    fn a_broken_template_or_a_missing_folder_is_refused_at_start() {
        let folder = tempfile::tempdir().unwrap();
        std::fs::write(folder.path().join(TEMPLATE), "{% if name %}unclosed").unwrap();
        assert!(matches!(
            Prompt::new(None, Some(folder.path().into()), Vec::new()),
            Err(PromptError::Template(_))
        ));

        let missing = folder.path().join("nowhere");
        assert!(matches!(
            Prompt::new(None, Some(missing), Vec::new()),
            Err(PromptError::Folder(_))
        ));
    }
}
