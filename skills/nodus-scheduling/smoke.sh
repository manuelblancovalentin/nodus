#!/usr/bin/env bash
# Smoke test of skills/nodus-scheduling/SKILL.md: runs the commands of the skill with the real nodus in a scratch store (NODUS_HOME). Writes nothing outside the scratch folder, needs no sudo, takes a few seconds.
#   NODUS_BIN=/path/to/nodus bash skills/nodus-scheduling/smoke.sh        (default: `nodus` on PATH; "skip" and exit 0 when it is not installed)
set -u
NODUS=${NODUS_BIN:-$(command -v nodus 2>/dev/null || true)}
[ -x "${NODUS:-}" ] || { echo "skip nodus is not installed on this machine"; exit 0; }
S=$(mktemp -d); trap 'rm -rf "$S"' EXIT
export NODUS_HOME="$S/store" NODUS_PROJECT=demo PATH="$(dirname "$NODUS"):$PATH"; cd "$S" || exit 1
fail=0
is() { if [ "$2" = "$3" ]; then echo "ok   $1"; else echo "FAIL $1: got '$2', wanted '$3'"; fail=1; fi; }
state() { nodus show --json "$1" | /usr/bin/python3 -I -c 'import json,sys; print(json.load(sys.stdin)["status"]["state"])'; }
nodus slots 1 >/dev/null; is "a slot limit can be set" $? 0
nodus submit -q -n first -- sleep 3 >/dev/null
nodus submit -q -n second -- true >/dev/null
nodus submit -q -n urgent -- true >/dev/null; nodus priority 5 urgent >/dev/null
is "a job waiting for a slot is shown as queued" "$(nodus ls | awk '$4 == "second" {print $2}')" queued
nodus show second | grep -q "slot"; is "show says it waits for a slot" $? 0
nodus wait -q first second urgent; is "queued jobs start when a slot frees" $? 0
nodus slots off >/dev/null 2>&1
nodus run -q -n slow --time-limit 1s -- sleep 30; is "a time limit stops the job (121)" $? 121
nodus run -q -n steps -- sh -c 'nodus progress --steps prep train; nodus progress 1/1 --step prep; echo "train 2/4" >> "${NODUS_PROGRESS:-/dev/null}"' >/dev/null
nodus show steps | grep -q train; is "show prints the milestones" $? 0
nodus progress 0.5 >/dev/null 2>&1; [ $? -ne 0 ]; is "progress outside a job is refused, not recorded" $? 0
nodus --read-only priority 1 urgent >/dev/null 2>&1; is "read-only refuses to change priority" $? 2
is "progress-only hides the command" "$(nodus --progress-only show steps | grep -c 'nodus progress')" 0
exit $fail
