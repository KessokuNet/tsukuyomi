#!/usr/bin/env python3
"""Count what in the legacy pi_entries can be attached to the gateway log.

Run against a legacy `.surql` export (or its gunzipped text):

    scripts/count-pi-joins.py kaguya-20261211T182700Z.surql.gz

It answers one question with numbers: of the model-context turns in `pi_entries`, how many name
a conversation that `pots_gw_messages` also names, and how many name nothing. "Resolve" here
means exactly that — the address parsed out of the turn's `Place:` line is one of the `place`
values in the log. It is not a guess about intent, and it is not a join on a field, because
there is no field.

The counters are printed with unambiguous denominators: rows seen (the `id: pi_entries:…` field
of every row on an INSERT line), rows carrying a `record`, rows whose `record` parsed, then the
user turns split by kind. Every row is counted; a row whose `record` does not parse is
unparseable, never invisible.
"""

import collections
import gzip
import json
import re
import sys

# A row starts at its `id` field. In this export the id is not the first field
# (`commit_seq, conversation_id, id, record, …`), so the marker is `, id: pi_entries:`, and the
# row's text runs to the next row's marker.
#
# The marker must be found outside string literals: a record's own content can contain it (one
# row's tool output lists further ids), and splitting there cuts a row in half and hides its
# record. Strings also come in both quote styles and may contain the other one unescaped — an
# apostrophe inside a double-quoted record is literal — so the scan is delimiter-aware: it finds
# the next quote or marker, and a quote swallows its whole string (escapes included) before
# anything inside it is considered.
ROW = re.compile(r"(?:[{,]\s*)id: pi_entries:`?([A-Za-z0-9_]+)`?")
TOKEN = re.compile(r"""'|"|`|(?:[{,]\s*id: pi_entries:)""")
STRING = {
    "'": re.compile(r"'(?:[^'\\]|\\.)*'"),
    '"': re.compile(r'"(?:[^"\\]|\\.)*"'),
    # A record id with punctuation in it is written between backticks, as
    # `pots_gw_messages:x`a2a:emergency/…`` is in this export.
    "`": re.compile(r"`(?:[^`\\]|\\.)*`"),
}
# A record value is a SurrealQL string in either quote style: this export writes 418 rows of a
# 1,000-row line single-quoted and 582 double-quoted, choosing whichever needs fewer escapes.
# A reader that knows only one style sees 41% of the table and reports the rest as nothing.
RECORD = re.compile(r"""record: (?:'((?:[^'\\]|\\.)*)'|"((?:[^"\\]|\\.)*)")""")
PLACE = re.compile(r"^Place: .*?\((\S+), (\w+)\)", re.M)
TABLE = re.compile(r"^-- TABLE DATA: (.+)$")


def row_starts(line: str) -> list[re.Match[str]]:
    """The `id` field of every row on an INSERT line, skipping string contents."""
    found: list[re.Match[str]] = []
    position = 0
    while True:
        token = TOKEN.search(line, position)
        if token is None:
            return found
        text = token.group(0)
        if text in STRING:
            string = STRING[text].match(line, token.start())
            # An unterminated string is malformed; step over the quote and keep counting rather
            # than let one bad row hide every row after it.
            position = string.end() if string else token.start() + 1
            continue
        field = ROW.match(line, token.start())
        if field is not None:
            found.append(field)
        position = token.end()

def unescape(text: str, quote: str = "'") -> str:
    """SurrealQL escapes: the delimiter and a backslash."""
    return text.replace("\\" + quote, quote).replace("\\\\", "\\")


def open_text(path: str):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", errors="replace")
    return open(path, "rt", errors="replace")


def text_of(item: dict) -> str:
    """A model item's words: its content string, or its text parts joined."""
    content = item.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "\n".join(
            part.get("text", "")
            for part in content
            if isinstance(part, dict) and isinstance(part.get("text"), str)
        )
    return ""


def main(path: str) -> int:
    log_places: set[str] = set()
    entries = {
        "rows": 0,
        "rows_duplicate": 0,
        "rows_with_record": 0,
        "rows_no_record": 0,
        "rows_record_unreadable": 0,
        "rows_not_json": 0,
        "model_items": collections.Counter(),
        "user_turns": 0,
        "user_wake": 0,
        "user_wake_with_place": 0,
        "user_wake_place_resolved": 0,
        "user_wake_place_unresolved": 0,
        "place_kind": collections.Counter(),
        "user_other": collections.Counter(),
    }

    # Two passes, because the export is not in dependency order: `pi_entries` comes before
    # `pots_gw_messages`, so a single pass resolves every wake address against an empty set.
    seen_ids: set[str] = set()
    with open_text(path) as stream:
        table = None
        for line in stream:
            marker = TABLE.match(line)
            if marker:
                table = marker.group(1).strip()
                continue
            if table == "pots_gw_messages":
                # Every occurrence, not the first: one INSERT line carries many rows. Both quote
                # styles, for the same reason as `record` above.
                log_places.update(re.findall(r"\bplace: '([^']*)'", line))
                log_places.update(re.findall(r'\bplace: "([^"]*)"', line))

    with open_text(path) as stream:
        table = None
        for line in stream:
            marker = TABLE.match(line)
            if marker:
                table = marker.group(1).strip()
                continue
            if table != "pi_entries" or not line.startswith("INSERT ["):
                continue
            starts = row_starts(line)
            entries["rows"] += len(starts)
            for position, start in enumerate(starts):
                end = starts[position + 1].start() if position + 1 < len(starts) else len(line)
                if start.group(1) in seen_ids:
                    entries["rows_duplicate"] += 1
                seen_ids.add(start.group(1))
                match = RECORD.search(line, start.end(), end)
                if match is None:
                    # `record: ` present but its string unreadable is a bug in this reader, not a
                    # fact about the data; a row with no `record` at all is a fact. Keep them apart.
                    if "record: " in line[start.end() : end]:
                        entries["rows_record_unreadable"] += 1
                    else:
                        entries["rows_no_record"] += 1
                    continue
                entries["rows_with_record"] += 1
                try:
                    record = json.loads(
                        unescape(match.group(1), "'") if match.group(1) is not None else unescape(match.group(2), '"')
                    )
                except json.JSONDecodeError:
                    entries["rows_not_json"] += 1
                    continue
                if not isinstance(record, dict):
                    entries["rows_not_json"] += 1
                    continue
                for item in record.get("model") or []:
                    if not isinstance(item, dict):
                        continue
                    role = str(item.get("role", "?"))
                    entries["model_items"][role] += 1
                    if role != "user":
                        continue
                    entries["user_turns"] += 1
                    text = text_of(item)
                    if "[wake]" not in text:
                        entries["user_other"][text[:24].replace("\n", " ")] += 1
                        continue
                    entries["user_wake"] += 1
                    found = PLACE.search(text)
                    if not found:
                        continue
                    entries["user_wake_with_place"] += 1
                    entries["place_kind"][found.group(2)] += 1
                    if found.group(1) in log_places:
                        entries["user_wake_place_resolved"] += 1
                    else:
                        entries["user_wake_place_unresolved"] += 1

    wake_no_place = entries["user_wake"] - entries["user_wake_with_place"]
    other = entries["user_turns"] - entries["user_wake"]
    unresolved = entries["user_wake_place_unresolved"]
    non_attaching = wake_no_place + other + unresolved

    # A row is one of: no `record`, a `record` that parsed, a `record` that did not. Nothing else
    # is allowed to vanish between the counts, and the parts are made to add up before printing.
    if entries["rows_with_record"] + entries["rows_no_record"] + entries["rows_record_unreadable"] != entries["rows"]:
        print("internal: rows do not partition", file=sys.stderr)
        return 3
    if entries["user_turns"] != entries["user_wake"] + other:
        print("internal: user turns do not partition", file=sys.stderr)
        return 3
    if entries["user_wake"] != entries["user_wake_with_place"] + wake_no_place:
        print("internal: wakes do not partition", file=sys.stderr)
        return 3
    if entries["user_turns"] - entries["user_wake_place_resolved"] != non_attaching:
        print("internal: non-attaching sum is wrong", file=sys.stderr)
        return 3

    print(f"log places seen:                     {len(log_places)}")
    print(f"pi_entries rows seen:                {entries['rows']}")
    print(f"  duplicate ids:                     {entries['rows_duplicate']}")
    print(f"  with a record field:               {entries['rows_with_record']}")
    print(f"    parsed:                          {entries['rows_with_record'] - entries['rows_not_json']}")
    print(f"    unparseable (JSON):              {entries['rows_not_json']}")
    print(f"  without a record field:            {entries['rows_no_record']}")
    if entries["rows_record_unreadable"]:
        print(f"  record present, not readable:      {entries['rows_record_unreadable']}")
    print(f"model items:                         {dict(entries['model_items'])}")
    print(f"user turns:                          {entries['user_turns']}")
    print(f"  [wake] prompts:                    {entries['user_wake']}")
    print(f"    with a Place: line:              {entries['user_wake_with_place']}")
    print(f"      address in the log:            {entries['user_wake_place_resolved']}")
    print(f"      address not in the log:        {entries['user_wake_place_unresolved']}")
    print(f"    [wake] with no Place: line:      {wake_no_place}")
    print(f"  not a wake prompt:                 {other}")
    print(f"Place: kinds:                        {dict(entries['place_kind'])}")
    print(f"non-attaching user turns:            {non_attaching} = {wake_no_place} (wake, no Place) + {other} (not a wake) + {unresolved} (wake, address absent from log)")
    print("non-wake openings (first 5):")
    for opening, count in entries["user_other"].most_common(5):
        print(f"  {count:>6}  {opening!r}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__.strip().splitlines()[3], file=sys.stderr)
        raise SystemExit(2)
    raise SystemExit(main(sys.argv[1]))
