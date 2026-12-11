#!/usr/bin/env bash
# Smoke test of skills/nodus-observe/SKILL.md: runs the commands of the skill with the real nodus in a scratch store (NODUS_HOME). Writes nothing outside the scratch folder, needs no sudo, takes a few seconds.
#   NODUS_BIN=/path/to/nodus bash skills/nodus-observe/smoke.sh        (default: `nodus` on PATH; "skip" and exit 0 when it is not installed)
set -u
NODUS=${NODUS_BIN:-$(command -v nodus 2>/dev/null || true)}
[ -x "${NODUS:-}" ] || { echo "skip nodus is not installed on this machine"; exit 0; }
S=$(mktemp -d); trap 'rm -rf "$S"' EXIT
export NODUS_HOME="$S/store" NODUS_PROJECT=demo PATH="$(dirname "$NODUS"):$PATH"; cd "$S" || exit 1
fail=0
is() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: got '$2', wanted '$3'"; fail=1; fi; }
state() { nodus show --json "$1" | /usr/bin/python3 -I -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])'; }
sleep 60 & P=$!
nodus adopt $P -n seen --dry-run >/dev/null 2>&1; is "a dry run works" $? 0
is "and records nothing" "$(nodus ls -a --json 2>/dev/null | grep -c seen)" 0
nodus adopt $P -n seen >/dev/null 2>&1; is "adopt registers a process" $? 0
nodus observations | grep -q seen; is "observations lists it" $? 0
nodus cancel seen >/dev/null 2>&1; kill -0 $P 2>/dev/null; is "cancel does not touch the process" $? 0
nodus submit -q -n next --after seen -- true >/dev/null 2>&1; [ $? -ne 0 ]; is "no job can depend on it" $? 0
nodus unobserve seen >/dev/null 2>&1; kill -0 $P 2>/dev/null; is "nor does unobserve" $? 0
kill $P 2>/dev/null; wait $P 2>/dev/null
(sleep 3; echo '{"exit_code": 0}' > "$S/done.json") & Q=$!
nodus adopt $Q -n rec --completion-file "$S/done.json" >/dev/null 2>&1; wait $Q; sleep 4
is "a completion record gives the outcome" "$(nodus ls >/dev/null; state rec)" succeeded
sleep 2 & W=$!; nodus adopt $W -n gone >/dev/null 2>&1; wait $W; sleep 3
is "without one the end is unknown" "$(nodus ls >/dev/null; state gone)" unknown
nodus resolve gone --as succeeded --note checked >/dev/null 2>&1; is "resolve records what the person found" "$(state gone)" succeeded
exit $fail
