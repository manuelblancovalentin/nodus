#!/usr/bin/env bash
# Smoke test of skills/nodus-diagnose/SKILL.md: runs the commands of the skill with the real nodus in a scratch store (NODUS_HOME). Writes nothing outside the scratch folder, needs no sudo, takes a few seconds.
#   NODUS_BIN=/path/to/nodus bash skills/nodus-diagnose/smoke.sh        (default: `nodus` on PATH; "skip" and exit 0 when it is not installed)
set -u
NODUS=${NODUS_BIN:-$(command -v nodus 2>/dev/null || true)}
[ -x "${NODUS:-}" ] || { echo "skip nodus is not installed on this machine"; exit 0; }
S=$(mktemp -d); trap 'rm -rf "$S"' EXIT
export NODUS_HOME="$S/store" NODUS_PROJECT=demo PATH="$(dirname "$NODUS"):$PATH"; cd "$S" || exit 1
fail=0
is() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: got '$2', wanted '$3'"; fail=1; fi; }
state() { nodus show --json "$1" | /usr/bin/python3 -I -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])'; }
nodus run -q -n nocmd -- /no/such/command 2>/dev/null; is "a command that does not exist gives 124" $? 124
nodus show nocmd | grep -q evidence; is "show prints the evidence" $? 0
nodus run -q -n slow --time-limit 1s --grace 1 -- sleep 60; is "a time limit gives 121" $? 121
is "its state" "$(state slow)" timed_out
nodus slots 1 >/dev/null; nodus submit -q -n a -- sleep 3 >/dev/null; nodus submit -q -n b -- true >/dev/null
nodus show b | grep -q 'waiting for 1 slot'; is "show says why a job is queued" $? 0
nodus wait -q a b; is "both end" $? 0; nodus slots off >/dev/null
sleep 2 & P=$!; nodus adopt $P -n seen >/dev/null 2>&1; wait $P; sleep 3
is "an observed process that vanished is unknown" "$(nodus ls >/dev/null; state seen)" unknown
nodus rerun seen >/dev/null 2>&1; [ $? -ne 0 ]; is "and is not rerun" $? 0
exit $fail
