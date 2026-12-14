-- 0031_artifact_visibility — an artifact visibility tag, unlisted by default.
--
-- `visibility` decides two things, in stages. Today (this slice) it decides
-- only whether the artifact appears in the viewer list (`tsukuyomi-web`'s
-- `GET /` and `GET /api/artifacts`): only `listed` does; `unlisted` and
-- `private` never do. The bot's own `artifact_list` tool sees every artifact
-- either way — the filter is viewer-side, never in `Artifacts::list`.
--
-- Next slice (OIDC, following this one) enforces the tag as access:
-- list routes require auth; `/view/{id}` and the bytes/metadata routes
-- allow anonymous only when `unlisted`; `listed` requires auth; `private`
-- requires auth plus owner match against `by`. Until then `private` is
-- merely not-listed, and the existing optional shared viewer token still
-- gates every route but `/healthz` exactly as before. `private` is a
-- reserved value, stored now so those rows need no second migration later.
--
-- `DEFAULT 'unlisted'` is the point: rows kept before this migration read
-- as unlisted, and a put that does not say is unlisted. First writer wins,
-- as with the artifact's other provenance fields (`0029`): a second put of
-- the same bytes does not restate it. Existing rows hold no value yet, and
-- on a SCHEMAFULL table with rows at compatibility level 4 the migration
-- must say what they become (`MIGRATE EXISTING ROWS`, as `0027` does):
-- none becomes 'unlisted', a stored 'listed'/'private' is kept.
--
-- `OVERWRITE`, as `0029` retypes `name`: when this migration first
-- reached production the field did not exist yet and `artifact_put`
-- (which writes it) failed; the bot added it by hand as `none | string`
-- via `memory_sql` (2026-12-14). A plain DEFINE would then fail with
-- "already exists"; OVERWRITE (which SurrealKit also rewrites
-- `IF NOT EXISTS` to when applying) retypes the hand-added field to
-- the union either way, and the MIGRATE clause backfills every row to
-- a real value, so no row is left holding NONE for readers to decode.
--
-- NOTE: numbered 0031 here; a sibling slice adds a different 0031 in its own
-- fork, and the parent renumbers at merge.

DEFINE FIELD OVERWRITE visibility ON artifact TYPE 'listed' | 'unlisted' | 'private' DEFAULT 'unlisted'
  MIGRATE EXISTING ROWS AS visibility_before_0031 USING <string> $value FALLBACK 'unlisted'
  COMMENT 'Viewer visibility: listed appears in the tsukuyomi-web list; unlisted (the default) is reachable by link and id only; private is reserved for owner-only access (enforced by the OIDC slice). No value hides an artifact from the bot artifact_list.';
