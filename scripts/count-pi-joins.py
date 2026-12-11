#!/usr/bin/env python3
"""Count what in pots' pi_entries can be attached to the gateway log.

Run against a pots `.surql` export (or its gunzipped text):

    scripts/count-pi-joins.py kaguya-20261211T182700Z.surql.gz

It answers one question with numbers: of the model-context turns in `pi_entries`, how many name
a conversation that `pots_gw_messages` also names, and how many name nothing. "Resolve" here
means exactly that — the address parsed out of the turn's `Place:` line is one of the `place`
values in the log. It is not a guess about intent, and it is not a join on a field, because
there is no field.

The counters are printed with unambiguous denominators: records seen, records parsed, records
that did not parse, then the user turns split by kind.
"""

import collections
import gzip
import json
import re
import sys

RECORD = re.compile(r"record: '((?:[^'\\]|\\\\.)*)'")
PLACE = re.compile(r"^Place: .*?\((\S+), (\w+)\)", re.M)
TABLE = re.compile(r"^-- TABLE DATA: (.+)$")


def unescape(text: str) -> str:
    """SurrealQL single-quoted escapes: \\' and \\\\ only."""
    return text.replace("\\'", "'").replace("\\\\", "\\")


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
    with open_text(path) as stream:
        table = None
        for line in stream:
            marker = TABLE.match(line)
            if marker:
                table = marker.group(1).strip()
                continue
            if table == "pots_gw_messages":
                # Every occurrence, not the first: one INSERT line carries many rows.
                log_places.update(re.findall(r"\bplace: '([^']*)'", line))

    with open_text(path) as stream:
        table = None
        for line in stream:
            marker = TABLE.match(line)
            if marker:
                table = marker.group(1).strip()
                continue
            if table != "pi_entries" or not line.startswith("INSERT ["):
                continue
            for match in RECORD.finditer(line):
                entries["rows"] += 1
                try:
                    record = json.loads(unescape(match.group(1)))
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

    non_attaching = entries["user_turns"] - entries["user_wake_place_resolved"]
    wake_no_place = entries["user_wake"] - entries["user_wake_with_place"]
    other = entries["user_turns"] - entries["user_wake"]

    print(f"log places seen:                     {len(log_places)}")
    print(f"pi_entries records seen:             {entries['rows']}")
    print(f"  parsed:                            {entries['rows'] - entries['rows_not_json']}")
    print(f"  unparseable (JSON):                {entries['rows_not_json']}")
    print(f"model items:                         {dict(entries['model_items'])}")
    print(f"user turns:                          {entries['user_turns']}")
    print(f"  [wake] prompts:                    {entries['user_wake']}")
    print(f"    with a Place: line:              {entries['user_wake_with_place']}")
    print(f"      address in the log:            {entries['user_wake_place_resolved']}")
    print(f"      address not in the log:        {entries['user_wake_place_unresolved']}")
    print(f"    [wake] with no Place: line:      {wake_no_place}")
    print(f"  not a wake prompt:                 {other}")
    print(f"Place: kinds:                        {dict(entries['place_kind'])}")
    print(f"non-attaching user turns:            {non_attaching} = {wake_no_place} + {other}")
    print("non-wake openings (first 5):")
    for opening, count in entries["user_other"].most_common(5):
        print(f"  {count:>6}  {opening!r}")
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__.strip().splitlines()[3], file=sys.stderr)
        raise SystemExit(2)
    raise SystemExit(main(sys.argv[1]))
