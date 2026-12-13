#!/usr/bin/env bash
# Live-instance smoke loop for a running tsukuyomi bot — not a CI suite.
#
# What it proves: preflight (card, /trace auth, SurrealDB); A streamed
# conversation roundtrip; B python_codemode print+return+tools.read (print
# regression: prints return as logs, not "unparseable output"); C a `task`
# settles to child.state=done (unquoted `state = done` left tasks working);
# D a one-shot `background` job fires leaving a marker (`routine.enabled`
# missing on long-lived DBs refused all routines; fresh-DB suites miss it);
# E /trace replay carries model.call/model.reply spans (+ tool.call for
# python_codemode if B ran); F a background reader tails /trace live from
# loop start, proving the endpoint streams turns/spans as they happen
# (the tail reader is the live proof; E is the replay proof).
# A-D drive the A2A streaming send — SendStreamingMessage on a v1 card,
# message/stream on a legacy one — consuming SSE to its terminal status
# (not unary message/send, not ACP). Assertions are structural (stream
# event kinds, final text, DB rows, markers, span attrs), never exact prose:
# prompts are direct instructions, wording is the model's own.
# Prerequisites: bot + toolserver + SurrealDB + NATS already running (this script
# never starts/stops anything), curl + python3 (+ surreal CLI, else HTTP /sql
# fallback), a live model + token. Deterministic suites stay in cargo nextest.
# No form scenario: this worktree has no runtime form tool (Discord forms are files).
#
# Env (real env wins, then ./.env; values never printed): TSUKUYOMI_A2A_URL
# (default http://127.0.0.1:7420), TSUKUYOMI_A2A_TOKEN_NAME (var naming the
# bearer, default TSUKUYOMI_A2A_TOKEN, may be unset tokenless), SURREAL_ENDPOINT/
# _USER/_PASS/_NAMESPACE/_DATABASE (defaults 127.0.0.1:8000, root/root compose
# stack, tsukuyomi/kaguya; SURREALDB_AUTH/SURREAL_AUTH supplies user:pass when
# user/pass unset), E2E_SEND_TIMEOUT=180 E2E_TASK_TIMEOUT=120 E2E_BG_TIMEOUT=120
# E2E_POLL=3 (seconds between DB polls) E2E_TRACE_TIMEOUT=1200 (live tail bound).
set -u
PASS_N=0
FAIL_N=0
TRACE_PID=""
pass() { PASS_N=$((PASS_N + 1)); printf 'PASS %s\n' "$1"; }
fail() { FAIL_N=$((FAIL_N + 1)); printf 'FAIL %s\n' "$1"; }
note() { printf '     %s\n' "$1"; }
SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
REPO_ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
WORK=$(mktemp -d /tmp/tsukuyomi-e2e.XXXXXX) || { echo "cannot make scratch dir"; exit 1; }
LOOP_START=$(date -u +%Y-%m-%dT%H:%M:%SZ)
RUN_ID="$(date -u +%s)-$$"
PRINT_MARKER="E2E_PRINT_${RUN_ID}"; READ_MARKER="E2E_READ_${RUN_ID}"
TASK_MARKER="E2E_TASK_${RUN_ID}"; BG_MARKER="E2E_BG_${RUN_ID}"; COMPUTED=4642
JOB_NAME="e2e-${RUN_ID}"; READ_FILE="$WORK/read.txt"; BG_OUT="$WORK/bg-out.txt"
SEND_TIMEOUT="${E2E_SEND_TIMEOUT:-180}"; TASK_TIMEOUT="${E2E_TASK_TIMEOUT:-120}"
BG_TIMEOUT="${E2E_BG_TIMEOUT:-120}"; POLL="${E2E_POLL:-3}"; TRACE_TIMEOUT="${E2E_TRACE_TIMEOUT:-1200}"
printf '%s\n' "$READ_MARKER" > "$READ_FILE"
for dep in curl python3; do command -v "$dep" >/dev/null 2>&1 || fail "deps/$dep found in PATH"; done
# --- python helper: JSON/text work lives here, not in fragile grep-of-JSON ---
PY="$WORK/helper.py"
cat > "$PY" <<'PY'
import base64, json, os, re, sys
mode = sys.argv[1]
def load(p):
    with open(p) as f: return json.load(f)
def parts_text(ps): return "\n".join(str(p["text"]) for p in (ps or []) if isinstance(p, dict) and p.get("text"))
def message_text(m): return parts_text(m.get("parts")) if isinstance(m, dict) else ""
def find_field(o, k):
    if isinstance(o, dict):
        if isinstance(o.get(k), str): return o[k]
        vals = o.values()
    elif isinstance(o, list): vals = o
    else: return None
    for v in vals:
        got = find_field(v, k)
        if got is not None: return got
if mode == "envfile":
    path, name = sys.argv[2], sys.argv[3]
    for line in open(path):
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line: continue
        k, v = line.split("=", 1); v = v.strip()
        if k.strip().removeprefix("export ").strip() != name: continue
        if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'": v = v[1:-1]
        print(v); sys.exit(0)
    sys.exit(1)
elif mode == "decodebasic":
    v = os.environ.get(sys.argv[2], "")
    if v.startswith("Basic "):
        try: print(base64.b64decode(v[6:]).decode())
        except Exception: sys.exit(1)
    elif ":" in v: print(v)
    else: sys.exit(1)  # user:pass form
elif mode == "cardmode":
    versions, stack = [], [load(sys.argv[2])]
    while stack:
        o = stack.pop()
        if isinstance(o, dict):
            versions += [v for k, v in o.items() if k.lower() in ("protocolversion", "protocol_version") and isinstance(v, str)]
            stack += list(o.values())
        elif isinstance(o, list): stack += o
    print("v1" if any(v.startswith("1") for v in versions) else "legacy")
elif mode == "build":
    flavor, ctx, mid, promptfile, out = sys.argv[2:7]
    text = open(promptfile).read()
    if flavor == "v1":
        msg = {"role": "ROLE_USER", "parts": [{"text": text, "mediaType": "text/plain"}], "messageId": mid, "contextId": ctx}; method = "SendStreamingMessage"
    else:
        msg = {"kind": "message", "role": "user", "parts": [{"kind": "text", "text": text}], "messageId": mid, "contextId": ctx}; method = "message/stream"
    req = {"jsonrpc": "2.0", "id": mid, "method": method, "params": {"message": msg}}
    json.dump(req, open(out, "w"))
elif mode == "stream":
    # Consume A2A SSE envelopes to completion: v1 protojson ({task|statusUpdate|
    # artifactUpdate|message}, TASK_STATE_*) or legacy ({kind:...}, completed|...).
    # Final text = terminal status message, else folded `answer` artifact.
    want_tool = sys.argv[3] == "1"
    events = tool_chunks = 0; state = final = answer = tool_text = ""; failed = False
    STATES = {0: "UNSPECIFIED", 1: "SUBMITTED", 2: "WORKING", 3: "COMPLETED", 4: "FAILED", 5: "CANCELED", 6: "INPUT_REQUIRED", 7: "REJECTED", 8: "AUTH_REQUIRED"}
    def norm_state(s):
        if isinstance(s, int): return STATES.get(s, "UNKNOWN")
        return str(s or "").upper().replace("-", "_").removeprefix("TASK_STATE_")
    for line in open(sys.argv[2], errors="replace"):
        if not line.startswith("data:"): continue
        try: env = json.loads(line[5:])
        except Exception: continue
        if not isinstance(env, dict) or env.get("error"): failed = True; continue
        r = env.get("result")
        if not isinstance(r, dict): continue
        events += 1; kind = r.get("kind")
        au = r.get("artifactUpdate") if isinstance(r.get("artifactUpdate"), dict) else (r if kind == "artifact-update" else None)
        su = r.get("statusUpdate") if isinstance(r.get("statusUpdate"), dict) else (r if kind == "status-update" else None)
        task = r.get("task") if isinstance(r.get("task"), dict) else (r if kind == "task" else None)
        if au is not None:
            art = au.get("artifact") or {}; txt = parts_text(art.get("parts"))
            aid = art.get("artifactId") or art.get("id") or ""; aname = art.get("name") or ""
            meta = art.get("metadata") or {}
            if aname == "python_codemode" or meta.get("tool") == "python_codemode":
                tool_chunks += 1; tool_text = tool_text + txt if au.get("append") else txt
            elif aid == "answer" or aname == "answer":
                answer = answer + txt if au.get("append") else txt
        elif su is not None:
            st = su.get("status") or {}; state = norm_state(st.get("state")) or state
            if message_text(st.get("message")): final = message_text(st["message"])
        elif task is not None:
            st = task.get("status") or {}; state = norm_state(st.get("state")) or state  # opening task: working
        elif isinstance(r.get("message"), dict):
            final = message_text(r["message"]); state = state or "COMPLETED"
        elif kind == "message" or r.get("parts"):
            final = message_text(r); state = state or "COMPLETED"
    text = final or answer
    open(sys.argv[4], "w").write(text)
    print(f"events={events} state={state or 'NONE'} tool_chunks={tool_chunks} final_len={len(text)}")
    sys.exit(0 if events and not failed and state == "COMPLETED" and text.strip() and (not want_tool or (tool_chunks and tool_text.strip())) else 1)
elif mode == "field":
    raw = open(sys.argv[2]).read()
    try:
        got = find_field(json.loads(raw), sys.argv[3])
        if got is not None: print(got); sys.exit(0)
    except Exception: pass
    m = re.search(r"\"?" + re.escape(sys.argv[3]) + r"\"?\s*[:=]\s*\"?'?([A-Za-z_][A-Za-z0-9_]*)\"?'?", raw)
    if m: print(m.group(1)); sys.exit(0)
    sys.exit(1)
elif mode == "trace":
    want_tool = sys.argv[3] == "1"
    model = tool = 0
    for line in open(sys.argv[2], errors="replace"):
        if not line.startswith("data:"): continue
        try: frame = json.loads(line[5:])
        except Exception: continue
        span, attrs = frame.get("span") or {}, (frame.get("span") or {}).get("attributes") or {}
        if frame.get("type") != "span.finished": continue
        if span.get("name") == "model.call" and str(attrs.get("model.reply") or "").strip(): model += 1
        if span.get("name") == "tool.call" and attrs.get("tool.name") == "python_codemode": tool += 1
    print(f"model={model} tool_codemode={tool}")
    sys.exit(0 if model >= 1 and (tool >= 1 or not want_tool) else 1)
elif mode == "livetrace":
    # Live tail: strict sequencing, a started+finished turn, non-empty span attrs (model.reply regression: DB correct, streamed {}).
    want_tool = sys.argv[3] == "1"
    seqs, seq_ok, turns, finished_turns = [], True, set(), set()
    model = tool = frames = 0
    for line in open(sys.argv[2], errors="replace"):
        if not line.startswith("data:"): continue
        try: frame = json.loads(line[5:])
        except Exception: continue
        if not isinstance(frame, dict): continue
        frames += 1
        seq = frame.get("sequence_number")
        if not isinstance(seq, int) or (seqs and seq <= seqs[-1]): seq_ok = False
        if isinstance(seq, int): seqs.append(seq)
        tid = frame.get("trace_id") or (frame.get("trace") or {}).get("id")
        if frame.get("type") == "trace.created" and (frame.get("trace") or {}).get("name") == "turn" and tid: turns.add(tid)
        if frame.get("type") == "trace.finished" and tid: finished_turns.add(tid)
        span = frame.get("span") or {}; attrs = span.get("attributes") or {}
        if frame.get("type") != "span.finished" or not attrs: continue
        if span.get("name") == "model.call" and str(attrs.get("model.reply") or "").strip(): model += 1
        if span.get("name") == "tool.call" and attrs.get("tool.name") == "python_codemode": tool += 1
    done_turns = len(turns & finished_turns)
    print(f"frames={frames} seq_ok={int(seq_ok)} turns_done={done_turns} model={model} tool_codemode={tool}")
    sys.exit(0 if seq_ok and frames and done_turns and model >= 1 and (tool >= 1 or not want_tool) else 1)
PY
# --- env: real env wins, then .env (named vars only, values never printed) --
ENV_FILE=""
for cand in "${TSUKUYOMI_ENV_FILE:-}" "./.env" "$REPO_ROOT/.env"; do
  if [ -n "$cand" ] && [ -f "$cand" ]; then ENV_FILE=$cand; break; fi
done
load_named() {
  local name=$1 val=""; eval "val=\${$name:-}"; [ -n "$val" ] && return 0
  if [ -n "$ENV_FILE" ]; then val=$(python3 "$PY" envfile "$ENV_FILE" "$name" 2>/dev/null || true); printf -v "$name" '%s' "$val"; fi
}
TOKEN_NAME="${TSUKUYOMI_A2A_TOKEN_NAME:-TSUKUYOMI_A2A_TOKEN}"
load_named "$TOKEN_NAME"
eval "TOKEN=\${$TOKEN_NAME:-}"
BASE="${TSUKUYOMI_A2A_URL:-http://127.0.0.1:7420}"; BASE="${BASE%/}"
SURREAL_ENDPOINT="${SURREAL_ENDPOINT:-http://127.0.0.1:8000}"; SURREAL_NS="${SURREAL_NAMESPACE:-tsukuyomi}"; SURREAL_DB="${SURREAL_DATABASE:-kaguya}"
SURR_USER="${SURREAL_USER:-}"; SURR_PASS="${SURREAL_PASS:-}"
if [ -z "$SURR_USER" ]; then
  load_named SURREALDB_AUTH
  load_named SURREAL_AUTH
  for src in SURREALDB_AUTH SURREAL_AUTH; do
    pair=$(python3 "$PY" decodebasic "$src" 2>/dev/null || true)
    if [ -n "$pair" ]; then SURR_USER=${pair%%:*}; SURR_PASS=${pair#*:}; break; fi
  done
fi
SURR_USER="${SURR_USER:-root}"
SURR_PASS="${SURR_PASS:-root}"
SURR_AUTH_HDR="${SURREALDB_AUTH:-}"
case "$SURR_AUTH_HDR" in
  Basic\ *) ;;
  *) SURR_AUTH_HDR=$(printf 'Basic %s' "$(printf '%s:%s' "$SURR_USER" "$SURR_PASS" | base64 | tr -d '\n')") ;;
esac
curl_auth() { if [ -n "$TOKEN" ]; then curl -H "Authorization: Bearer $TOKEN" "$@"; else curl "$@"; fi; }
stop_trace_reader() {
  [ -n "${TRACE_PID:-}" ] || return 0
  if kill -0 "$TRACE_PID" 2>/dev/null; then kill "$TRACE_PID" 2>/dev/null; wait "$TRACE_PID" 2>/dev/null; note "trace-live reader stopped at loop end"; else wait "$TRACE_PID" 2>/dev/null; note "trace-live reader had already exited (rc=$?)"; fi
  TRACE_PID=""
}
trap stop_trace_reader EXIT
# --- surreal: CLI first (older alias flags retried), HTTP /sql as fallback --
surreal_query() {
  local q=$1 out=$2 code nsflag dbflag
  if command -v surreal >/dev/null 2>&1; then
    for style in long short; do
      if [ "$style" = long ]; then nsflag=--namespace; dbflag=--database; else nsflag=--ns; dbflag=--db; fi
      surreal sql --endpoint "$SURREAL_ENDPOINT" --user "$SURR_USER" --pass "$SURR_PASS" "$nsflag" "$SURREAL_NS" "$dbflag" "$SURREAL_DB" --query "$q" >"$out" 2>"$out.err" && return 0
      grep -qiE 'unexpected|unknown argument|unrecognized' "$out.err" 2>/dev/null || break
    done
    return 1
  fi
  code=$(curl -s -o "$out" -w '%{http_code}' --max-time 15 \
    -H "Authorization: $SURR_AUTH_HDR" -H "Surreal-NS: $SURREAL_NS" -H "Surreal-DB: $SURREAL_DB" \
    -H 'Accept: application/json' --data-binary "$q" "$SURREAL_ENDPOINT/sql" 2>/dev/null || true)
  [ "$code" = "200" ]
}
# --- preflight ---------------------------------------------------------------
CODE=$(curl -s -o "$WORK/card.json" -w '%{http_code}' --max-time 10 \
  "$BASE/.well-known/agent-card.json" 2>/dev/null || true)
MODE=legacy
if [ "$CODE" = "200" ]; then pass "preflight/a2a-card http=200 $BASE"; MODE=$(python3 "$PY" cardmode "$WORK/card.json" 2>/dev/null || echo legacy); else fail "preflight/a2a-card http=${CODE:-none} at $BASE (is the bot running?)"; fi
if [ "$MODE" = "v1" ]; then STREAM_METHOD=SendStreamingMessage; else STREAM_METHOD=message/stream; fi
note "a2a flavor: $MODE (streaming send: $STREAM_METHOD)"
CODE=$(curl_auth -s -o "$WORK/trace-preflight.sse" -w '%{http_code}' --max-time 4 \
  "$BASE/trace?after=$LOOP_START&limit=1" 2>/dev/null || true)
if [ "$CODE" = "200" ]; then pass "preflight/trace authenticates"; else fail "preflight/trace http=${CODE:-none} (token set but rejected? /trace wired?)"; fi
if surreal_query "RETURN true;" "$WORK/surreal-preflight.json"; then pass "preflight/surrealdb reachable $SURREAL_ENDPOINT ns=$SURREAL_NS db=$SURREAL_DB"; else fail "preflight/surrealdb unreachable or refused at $SURREAL_ENDPOINT"; fi
# --- background live trace reader (scenario F) ------------------------------
# Tails /trace from loop start, concurrently with A-D, bounded by
# --max-time; killed and waited before the summary. Its death is recorded
# by stop_trace_reader, never fatal to scenario execution.
AID=(); [ -n "$TOKEN" ] && AID=(-H "Authorization: Bearer $TOKEN")
curl -N -s -o "$WORK/trace-live.sse" --max-time "$TRACE_TIMEOUT" "${AID[@]}" "$BASE/trace?after=$LOOP_START&limit=200" >/dev/null 2>&1 &
TRACE_PID=$!
note "trace-live reader launched (pid $TRACE_PID, bound ${TRACE_TIMEOUT}s)"
# --- stream helper: prompt file -> streaming send -> SSE -> final text ------
# Returns 0 only when the stream terminated completed with non-empty final
# text (and, when $5=1, carried python_codemode tool-call artifact chunks).
# STREAM_OUT carries the parser's event summary for the PASS/FAIL line.
send_stream() {
  local name=$1 promptfile=$2 resp=$3 textout=$4 want=${5:-0} code
  local payload="$WORK/$name.req.json"
  python3 "$PY" build "$MODE" "e2e-$name-$RUN_ID" "e2e-$name-$RUN_ID" "$promptfile" "$payload" || return 1
  local -a verhdr=()
  [ "$MODE" = "v1" ] && verhdr=(-H 'A2A-Version: 1.0')
  code=$(curl_auth -s -o "$resp" -w '%{http_code}' --max-time "$SEND_TIMEOUT" -H 'Content-Type: application/json' -H 'Accept: text/event-stream' "${verhdr[@]}" -d @"$payload" "$BASE/" 2>/dev/null || true)
  case "$code" in 2*) ;; *) STREAM_OUT="http=$code"; return 1 ;; esac
  STREAM_OUT=$(python3 "$PY" stream "$resp" "$want" "$textout" 2>/dev/null)
}
# --- A: conversation roundtrip ----------------------------------------------
printf 'Reply with exactly this word and nothing else: pong-%s\n' "$RUN_ID" > "$WORK/a.prompt.txt"
if send_stream a "$WORK/a.prompt.txt" "$WORK/a.stream.sse" "$WORK/a.txt" 0; then pass "scenario-A streamed roundtrip completed ($STREAM_OUT)"; else fail "scenario-A streamed roundtrip completed (${STREAM_OUT:-no completed stream})"; fi
# --- B: python_codemode print + tools.read (print-protocol regression) -----
cat > "$WORK/b.prompt.txt" <<EOF
Run the python_codemode tool with exactly this code as its \`code\` argument (timeout 30):
print("$PRINT_MARKER")
_content = tools.read({"path": "$READ_FILE"})
return "read=" + str(_content).strip() + "|computed=$COMPUTED"
Then reply with exactly the tool result text and nothing else.
EOF
B_OK=0
if send_stream b "$WORK/b.prompt.txt" "$WORK/b.stream.sse" "$WORK/b.txt" 1; then
  missing=""
  for want in "$PRINT_MARKER" "$READ_MARKER" "$COMPUTED"; do
    grep -Fq "$want" "$WORK/b.txt" || missing="$missing $want"
  done
  if [ -z "$missing" ]; then B_OK=1; pass "scenario-B python_codemode streamed tool+print+return ($STREAM_OUT)"; else fail "scenario-B python_codemode missing in final text:$missing ($STREAM_OUT)"; fi
else
  fail "scenario-B python_codemode stream/tool artifacts (${STREAM_OUT:-stream failed})"
fi
# --- C: background task settles (child.state = done, not working forever) --
printf "Use the task tool with action=start, title='e2e-smoke-%s', and brief exactly this text: 'Reply with exactly this text and do nothing else: %s'. Do not wait for the task. Then reply confirming you started it, including any task id the tool returned.\n" "$RUN_ID" "$TASK_MARKER" > "$WORK/c.prompt.txt"
send_stream c "$WORK/c.prompt.txt" "$WORK/c.stream.sse" "$WORK/c.txt" 0 || note "scenario-C start stream unusable (${STREAM_OUT:-none}); polling the store anyway"
STATE=""
END=$(( $(date +%s) + TASK_TIMEOUT ))
while :; do
  if surreal_query "SELECT state FROM child WHERE string::contains(brief, '$TASK_MARKER') ORDER BY started_at DESC LIMIT 1;" "$WORK/child.json"; then
    STATE=$(python3 "$PY" field "$WORK/child.json" state 2>/dev/null || true)
  fi
  case "$STATE" in done|failed|stopped) break ;; esac
  [ "$(date +%s)" -ge "$END" ] && break
  sleep "$POLL"
done
if [ "$STATE" = "done" ]; then pass "scenario-C task settled (child.state=done within ${TASK_TIMEOUT}s)"; else fail "scenario-C task settled (child.state=${STATE:-none} after ${TASK_TIMEOUT}s)"; fi
# --- D: one-shot background job fires (file marker + routine_run row) ------
printf "Use the background tool, not bash and not task, with name='%s' and command exactly this string: echo %s > %s . Do not pass a place. Then reply confirming the job started and giving its name.\n" "$JOB_NAME" "$BG_MARKER" "$BG_OUT" > "$WORK/d.prompt.txt"
send_stream d "$WORK/d.prompt.txt" "$WORK/d.stream.sse" "$WORK/d.txt" 0 || note "scenario-D start stream unusable (${STREAM_OUT:-none}); polling anyway"
RR=""
END=$(( $(date +%s) + BG_TIMEOUT ))
while :; do
  if surreal_query "SELECT result FROM routine_run WHERE routine IN (SELECT VALUE id FROM routine WHERE name = 'bg-$JOB_NAME') ORDER BY started_at DESC LIMIT 1;" "$WORK/rr.json"; then
    RR=$(python3 "$PY" field "$WORK/rr.json" result 2>/dev/null || true)
  fi
  if [ -f "$BG_OUT" ] && grep -Fq "$BG_MARKER" "$BG_OUT"; then break; fi
  [ "$(date +%s)" -ge "$END" ] && break
  sleep 2
done
if [ -f "$BG_OUT" ] && grep -Fq "$BG_MARKER" "$BG_OUT"; then pass "scenario-D background job fired (marker file; routine_run.result=${RR:-unknown})"; else fail "scenario-D background job fired (no marker after ${BG_TIMEOUT}s; routine_run.result=${RR:-none})"; fi
# --- E: trace spans ----------------------------------------------------------
curl_auth -s -o "$WORK/trace.sse" --max-time 10 "$BASE/trace?after=$LOOP_START&limit=200" >/dev/null 2>&1 || true
NEED_TOOL=0; [ "$B_OK" = "1" ] && NEED_TOOL=1
if TRACE_OUT=$(python3 "$PY" trace "$WORK/trace.sse" "$NEED_TOOL" 2>/dev/null); then pass "scenario-E trace model.call/model.reply spans ($TRACE_OUT)"; else fail "scenario-E trace model.call/model.reply spans (${TRACE_OUT:-unparseable trace})"; fi
# --- F: live trace tail ------------------------------------------------------
stop_trace_reader
if LIVE_OUT=$(python3 "$PY" livetrace "$WORK/trace-live.sse" "$NEED_TOOL" 2>/dev/null); then pass "scenario-F live trace tail streams turns/spans ($LIVE_OUT)"; else fail "scenario-F live trace tail streams turns/spans (${LIVE_OUT:-unparseable live trace})"; fi
printf 'e2e: %s passed, %s failed\n' "$PASS_N" "$FAIL_N"
note "scratch kept at $WORK (prompts, streams, trace.sse, trace-live.sse)"
[ "$FAIL_N" -eq 0 ]
