#!/usr/bin/env bash
# Checks the model with TLC, and compares the results with what is expected:
#
#   TLA_JAR=~/tla2tools.jar ./check.sh [part of a name ...]
#
# WORKERS is the number of threads (2), JAVA the command (java).
set -u
cd "$(dirname "$0")" || exit 1
: "${TLA_JAR:?set it to the path of tla2tools.jar}"
tmp=$(mktemp -d) || exit 1
trap 'rm -rf "${tmp:?}"' EXIT

# name, and the rule that has to be violated, or "holds"
checks='
safe-2conns             holds
safe-3conns             holds
live-2conns             holds
live-3conns             holds
bug-accepts-late        NoPanic
bug-answer-before-rdy   NoneAfterFailure
bug-calculates-early    WaitingIsQuiet
bug-closing-keeps-rdy   UsesBudget
bug-drops-remainder     UsesBudget
bug-give-up-closes      NoPanic
bug-ignores-pause       WithinBudget
bug-no-turns            NoStarving
bug-test-stays          Recovers
bug-timer-always-tests  StopIsFinal
reach-DialedLate        NeverDialedLate
reach-Highest           NeverHighest
reach-OldAnswer         NeverOldAnswer
reach-OldEndsIt         NeverOldEndsIt
reach-OverMIF           NeverOverMIF
reach-StopsInBackoff    NeverStopsInBackoff
'

failed=0
while read -r name expected; do
	[ -n "$name" ] || continue
	if [ $# -gt 0 ]; then
		wanted=
		for part in "$@"; do
			case $name in *"$part"*) wanted=1 ;; esac
		done
		[ -n "$wanted" ] || continue
	fi
	start=$SECONDS
	log=$tmp/$name.log
	"${JAVA:-java}" -Xmx3g -XX:+UseParallelGC -cp "$TLA_JAR" tlc2.TLC -workers "${WORKERS:-2}" \
		-noGenerateSpecTE -checkpoint 0 -metadir "$tmp/$name" -config "configs/$name.cfg" Consumer.tla \
		</dev/null >"$log" 2>&1
	if grep -q 'No error has been found' "$log"; then
		result=holds
	else
		result=$(sed -nE 's/^Error: (Invariant|Action property|Temporal property) ([A-Za-z]+) (is|was) violated.*/\2/p' "$log" | head -1)
	fi
	states=$(sed -nE 's/^.* generated, ([0-9]+) distinct states found.*/\1/p' "$log" | tail -1)
	status=ok
	if [ "$result" != "$expected" ]; then
		status="NOT AS EXPECTED ($expected)"
		failed=1
		grep -A3 '^Error' "$log" | head -8
	fi
	printf '%-24s  %-20s  %8s states  %4d s  %s\n' "$name" "${result:-error}" "$states" $((SECONDS - start)) "$status"
done <<EOF
$checks
EOF
exit $failed
