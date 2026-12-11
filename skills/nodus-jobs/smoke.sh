#!/usr/bin/env bash
# Smoke test of skills/nodus-jobs/SKILL.md: runs the commands of the skill with the real nodus in a scratch store (NODUS_HOME). Writes nothing outside the scratch folder, needs no sudo, takes a few seconds.
#   NODUS_BIN=/path/to/nodus bash skills/nodus-jobs/smoke.sh        (default: `nodus` on PATH; "skip" and exit 0 when it is not installed)
set -u
NODUS=${NODUS_BIN:-$(command -v nodus 2>/dev/null || true)}
[ -x "${NODUS:-}" ] || { echo "skip nodus is not installed on this machine"; exit 0; }
S=$(mktemp -d); trap 'rm -rf "$S"' EXIT
export NODUS_HOME="$S/store" NODUS_PROJECT=demo PATH="$(dirname "$NODUS"):$PATH"; cd "$S" || exit 1
fail=0
is() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: got '$2', wanted '$3'"; fail=1; fi; }
state() { nodus show --json "$1" | /usr/bin/python3 -I -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])'; }
nodus submit -q -n train --json -- sh -c 'for i in 1 2 3; do nodus progress $i/3; done; echo trained' >/dev/null
nodus wait -q train; is "wait exits 0 for a job that succeeded" $? 0
is "logs hold the output" "$(nodus logs -n 50 train)" trained
nodus run -q -n three -- sh -c 'exit 3'; is "run exits with the job's own code" $? 3
nodus run -q -n pipe --shell -- 'echo a b | wc -w' ; is "--shell runs a pipe" "$(nodus logs pipe)" 2
nodus submit -q -n long -- bash -c 'setsid sleep 4321 & wait' >/dev/null; sleep 1; nodus cancel long >/dev/null 2>&1; nodus wait -q long; is "a cancelled job gives 120" $? 120
is "cancel also stopped the detached child" "$(pgrep -fc '^sleep 4321')" 0
nodus rerun three >/dev/null 2>&1; nodus wait -q three; is "a rerun is a new attempt" "$(nodus logs --attempt 2 three >/dev/null 2>&1; echo $?)" 0
nodus --read-only submit -- true >/dev/null 2>&1; is "read-only refuses to submit" $? 2
exit $fail
