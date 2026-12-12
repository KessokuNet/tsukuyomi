#!/usr/bin/env python3
"""Import the legacy routines into tsukuyomi's `routine` table (idempotent).

Source (read-only): the `pots_bot_routines` rows in the `kaguya` SurrealDB
namespace, read over HTTP with the local store credential. The legacy store is
never written to.

Target: the `tsukuyomi` namespace / `kaguya` database `routine` table — the
shape `crates/tsukuyomi-store/src/schedule.rs` reads (`command` and
`timeout_ms` from 0003, `brief` from 0021, `kind` and `enabled` from 0026).

Kinds: the source's `note`/`run`/`child` map to tsukuyomi's `note`/`command`/`brief`
+ a `kind` column (`note`/`run`/`child`). Exactly one payload per routine,
as the source requires. `place` is written NONE for every row: a `run` keeps its
output on its run row and a `child` starts an ephemeral session, but a
`note` routine wakes nobody until a place is set on its row (the dry run
says which those are).

Enabled: everything imports enabled except the held set below — routines
whose firing belongs to the running bot until cutover. The held set is
tsukuyomi-review-loop (the Delta review megaroutine: its child brief drives
the migration thread, and firing it from tsukuyomi before tsukuyomi runs
turns would double-drive the loop) and board-work (child briefs that wake
the legacy main agent via `pots wake`; until tsukuyomi is the one running turns
they would wake the wrong bot). cappy flips `enabled` at cutover.

`next_at` is carried from the source when present and enabled; held routines keep
their source next time as a record but do not fire while held (the scheduler
settles held firings and never arms their holders). Interval next times are
recomputed from the source value; cron next times are the stored tsukuyomi
mirror, computed by this script's cron evaluator in the machine zone so a
dry run shows real firings.

Idempotent: upsert by `name` (the table's unique index). Re-running updates
the row in place; it never duplicates.

Usage:
  import-pots-routines.py [--dry-run] [--ns tsukuyomi] [--db kaguya]
                          [--source-ns kaguya] [--limit N]
Environment: SURREAL_USER/SURREAL_PASS (default: read
/var/lib/kaguya/.pots/secrets/surrealdb-local.env), or SURREALDB_AUTH
(`Basic base64(user:pass)`), SURREAL_URL (default http://127.0.0.1:8000).
"""
import argparse
import base64
import json
import os
import sys
import urllib.request
from datetime import datetime, timedelta, timezone

HELD = {"tsukuyomi-review-loop", "board-work"}
SOURCE_TABLE = "pots_bot_routines"


def auth_header() -> str:
    if os.environ.get("SURREALDB_AUTH"):
        v = os.environ["SURREALDB_AUTH"].strip()
        return v if v.startswith("Basic ") else f"Basic {v}"
    if os.environ.get("SURREAL_AUTH"):
        v = os.environ["SURREAL_AUTH"].strip()
        return v if v.startswith("Basic ") else f"Basic {v}"
    user = os.environ.get("SURREAL_USER")
    pw = os.environ.get("SURREAL_PASS")
    if not (user and pw):
        path = "/var/lib/kaguya/.pots/secrets/surrealdb-local.env"
        try:
            for line in open(path):
                line = line.strip()
                if "=" in line and not line.startswith("#"):
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
        except FileNotFoundError:
            pass
        user = os.environ.get("SURREAL_USER")
        pw = os.environ.get("SURREAL_PASS")
    if not (user and pw):
        raise SystemExit("no SurrealDB credential (SURREALDB_AUTH or SURREAL_USER/PASS)")
    return "Basic " + base64.b64encode(f"{user}:{pw}".encode()).decode()


def sql(url: str, ns: str, db: str, query: str):
    # Raw query body, text/plain — the /sql endpoint's form (see sr.sh);
    # a JSON envelope is echoed back unexecuted.
    req = urllib.request.Request(
        url.rstrip("/") + "/sql",
        data=query.encode(),
        headers={
            "Authorization": auth_header(),
            "surreal-ns": ns,
            "surreal-db": db,
            "Content-Type": "text/plain",
            "Accept": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        body = json.loads(r.read())
    out = []
    for stmt in body:
        if stmt.get("status") != "OK":
            raise SystemExit(f"SurrealQL failed: {stmt.get('result')} :: {query[:200]}")
        out.append(stmt.get("result"))
    return out


# --- cron: five fields, dom/dow ORed, strictly after (mirrors cron.rs) ---

def _field(spec: str, lo: int, hi: int, names=None):
    vals = set()
    for part in spec.split(","):
        part = part.strip().lower()
        if not part:
            raise ValueError(f"empty cron part in {spec!r}")
        step = 1
        if "/" in part:
            part, s = part.split("/", 1)
            step = int(s)
            if step <= 0:
                raise ValueError("cron step must be positive")
        def num(x):
            if names and x in names:
                return names.index(x) + (0 if names[0] == "jan" else 0)
            return int(x)
        # weekday names: sun=0..sat=6 (cron.rs DAYS order gives sun=0 via index;
        # values 7 normalized to 0 below by caller range)
        if part == "*":
            a, b = lo, hi
        elif "-" in part:
            x, y = part.split("-", 1)
            a, b = num(x), num(y)
        else:
            a = b = num(part)
        v = a
        while v <= b:
            vals.add(v)
            v += step
    return sorted(vals)


def cron_next(expr: str, after: datetime, tzname: str | None):
    """First firing strictly after `after` (aware UTC), in zone `tzname` (None=local)."""
    from zoneinfo import ZoneInfo

    tz = ZoneInfo(tzname) if tzname else datetime.now().astimezone().tzinfo
    f = expr.split()
    if len(f) != 5:
        raise ValueError(f"cron needs five fields: {expr!r}")
    months = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
    days = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"]
    minute = _field(f[0], 0, 59)
    hour = _field(f[1], 0, 23)
    dom = _field(f[2], 1, 31)
    month = _field(f[3], 1, 12, months)
    # dow: 0-7 with 7==0 (Sunday); names sun=0
    dow_raw = _field(f[4], 0, 7, days)
    dow = sorted({0 if v == 7 else v for v in dow_raw})
    dom_restricted = len(dom) < 31
    dow_restricted = len(dow) < 7
    local_after = after.astimezone(tz)
    start_date = local_after.date()
    start_time = local_after.time()
    for offset in range(366 * 4 + 2):
        d = start_date + timedelta(days=offset)
        if d.month not in month:
            continue
        cron_dow = (d.weekday() + 1) % 7  # Mon=0 python -> Sun=0 cron
        if dom_restricted and dow_restricted:
            if not (d.day in dom or cron_dow in dow):
                continue
        elif dom_restricted and d.day not in dom:
            continue
        elif dow_restricted and cron_dow not in dow:
            continue
        for h in hour:
            for m in minute:
                if offset == 0 and (h, m, 0) <= (start_time.hour, start_time.minute, start_time.second):
                    continue
                naive = datetime(d.year, d.month, d.day, h, m, 0)
                # fold=0 picks first occurrence on fall-back, like cron.rs
                aware = naive.replace(tzinfo=tz, fold=0)
                # skip nonexistent spring-forward times: round-trip check
                back = aware.astimezone(timezone.utc).astimezone(tz).replace(tzinfo=None)
                if back != naive:
                    continue
                return aware.astimezone(timezone.utc)
    return None


def lit(v):
    return json.dumps(v, ensure_ascii=False)


def instant(dt: datetime) -> str:
    return f'type::datetime({lit(dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z")})'


def parse_instant(v):
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return datetime.fromtimestamp(v / 1000, tz=timezone.utc)
    # RFC3339 string
    s = str(v).replace("Z", "+00:00")
    return datetime.fromisoformat(s).astimezone(timezone.utc)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--dry-run", action="store_true", help="print what would be written, write nothing")
    ap.add_argument("--ns", default=os.environ.get("SURREAL_NS", "tsukuyomi"))
    ap.add_argument("--db", default=os.environ.get("SURREAL_DB", "kaguya"))
    ap.add_argument("--source-ns", default="kaguya")
    ap.add_argument("--source-db", default="kaguya")
    ap.add_argument("--url", default=os.environ.get("SURREAL_URL", "http://127.0.0.1:8000"))
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()

    rows = sql(
        args.url, args.source_ns, args.source_db,
        f"SELECT name, every_ms, cron, note, run, child, timeout_ms, next_at, failing "
        f"FROM {SOURCE_TABLE} ORDER BY name;",
    )[0]
    if args.limit:
        rows = rows[: args.limit]
    now = datetime.now(timezone.utc)
    plan = []
    for r in rows:
        name = r["name"]
        kind = "run" if r.get("run") else "child" if r.get("child") else "note"
        payload = r.get("run") or r.get("child") or r.get("note") or ""
        enabled = name not in HELD
        # next_at: carry the source's when present; else compute (interval from now, cron after now)
        nxt = parse_instant(r.get("next_at"))
        if nxt is None and r.get("cron"):
            nxt = cron_next(r["cron"], now, None)
        if nxt is None and r.get("every_ms"):
            nxt = now + timedelta(milliseconds=int(r["every_ms"]))
        plan.append({
            "name": name, "kind": kind, "enabled": enabled,
            "every_ms": r.get("every_ms"), "cron": r.get("cron"),
            "timeout_ms": int(r.get("timeout_ms") or 0), "failing": bool(r.get("failing")),
            "next_at": nxt, "payload_len": len(payload),
            "row": r,
        })

    print(f"routines: {len(plan)}  (dry-run={args.dry_run}, target {args.ns}/{args.db}.routine)")
    for p in plan:
        r = p["row"]
        nxt = p["next_at"].strftime("%Y-%m-%dT%H:%M:%SZ") if p["next_at"] else "NONE"
        sched = f"cron {r['cron']!r}" if r.get("cron") else f"every {r.get('every_ms')}ms"
        print(f"  {p['name']:<22} kind={p['kind']:<5} {sched:<28} timeout={p['timeout_ms']}ms "
              f"enabled={p['enabled']} next_at={nxt} payload={p['payload_len']}B")
        if p["kind"] == "note":
            print("    ^^ place=NONE: a note routine wakes nobody until a place is set on its row")
    from collections import Counter
    print("  by kind:", dict(Counter(p["kind"] for p in plan)),
          "| enabled:", sum(p["enabled"] for p in plan),
          "| held:", [p["name"] for p in plan if not p["enabled"]])

    if args.dry_run:
        print("dry-run: nothing written")
        return 0

    # Upsert by name (unique index on routine.name), one SELECT then one
    # write per routine: a SELECT VALUE over no rows answers [], not NONE,
    # so the read-then-branch has to be here, not in SurrealQL.
    for p in plan:
        r = p["row"]
        nxt_expr = instant(p["next_at"]) if p["next_at"] else "NONE"
        sets = ", ".join([
            f"name = {lit(p['name'])}",
            "place = NONE",
            f"every_ms = {lit(p['every_ms']) if p['every_ms'] is not None else 'NONE'}",
            f"cron = {lit(p['cron']) if p['cron'] else 'NONE'}",
            "tz = NONE",
            f"note = {lit(r.get('note')) if p['kind']=='note' and r.get('note') else 'NONE'}",
            f"command = {lit(r.get('run')) if p['kind']=='run' and r.get('run') else 'NONE'}",
            f"brief = {lit(r.get('child')) if p['kind']=='child' and r.get('child') else 'NONE'}",
            f"kind = {lit(p['kind'])}",
            f"timeout_ms = {p['timeout_ms']}",
            f"enabled = {'true' if p['enabled'] else 'false'}",
            f"failing = {'true' if p['failing'] else 'false'}",
            f"next_at = {nxt_expr}",
        ])
        existing = sql(args.url, args.ns, args.db,
                       f"SELECT VALUE <string> id FROM routine WHERE name = {lit(p['name'])} LIMIT 1;")[0]
        if existing:
            target = existing[0]
            if not str(target).startswith("routine:"):
                raise SystemExit(f"unexpected routine id for {p['name']}: {target!r}")
            sql(args.url, args.ns, args.db, f"UPDATE {target} SET {sets};")
        else:
            sql(args.url, args.ns, args.db, f"CREATE routine SET {sets};")
    after = sql(args.url, args.ns, args.db, "SELECT name, kind, enabled, timeout_ms FROM routine ORDER BY name;")[0]
    print(f"written: {len(after)} routine rows in target")
    for row in after:
        print(f"  {row['name']:<22} kind={row.get('kind')} enabled={row.get('enabled')} timeout={row.get('timeout_ms')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
