#!/usr/bin/env bash
# Puts each bug listed below back, one at a time, with go test -overlay, and
# checks that it is caught. The tree is not touched. It
# exits 0 only when every bug is caught.
#
#   scripts/bugs.sh             each bug: the package's tests fail, and
#                               which did
#   scripts/bugs.sh fuzz [time] each bug the fuzzer is to find (its promises
#                               are not -): FuzzEngines breaks one of them, in
#                               one of 20 replays of the
#                               tracked corpus, or else, when they all pass,
#                               by fuzzing within time (default 10m), in a
#                               copy of the tree whose corpus passes 20
#                               replays, each bug from the tracked corpus
#                               alone
#   scripts/bugs.sh list [fuzz] the names of the bugs, or of those the
#                               fuzzer is to find
#
# BUGS, a comma-separated list of names, puts only those back.
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
mode=${1:-tests}
fuzztime=${2:-10m}
fuzzonly=false
usage() {
  echo "usage: scripts/bugs.sh [tests | fuzz [time] | list [fuzz]]" >&2
  exit 2
}
# A positive duration, 1.5m or 2h30m say, or a count of runs, 20x.
duration='^(([0-9]+(\.[0-9]*)?|\.[0-9]+)(ms|s|m|h))+$|^[1-9][0-9]*x$'
[ $# -le 2 ] || usage
case $mode in
tests) [ $# -le 1 ] || usage ;;
fuzz) [[ $fuzztime =~ $duration && $fuzztime =~ [1-9] ]] || usage ;;
list)
  case ${2:-} in
  "") ;;
  fuzz) fuzzonly=true ;;
  *) usage ;;
  esac
  ;;
*) usage ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

# corpus resets the copy's fuzz corpus to the files git tracks.
corpus() {
  rm -rf "$tree/testdata/fuzz" "$GOCACHE/fuzz"
  git -C "$root" ls-files -z testdata/fuzz | (cd "$root" && xargs -0 -I{} rsync -R {} "$tree/")
}

tree=$root
if [ "$mode" = fuzz ]; then
  tree=$tmp/tree
  rsync -a --exclude .git --exclude .claude --exclude 'go.work*' --exclude testdata/fuzz "$root/" "$tree/"
  export GOWORK=off GOCACHE=$tmp/gocache
  corpus
  if ! (cd "$tree" && go test -count=20 -run '^FuzzEngines$' .) >"$tmp/clean.txt" 2>&1; then
    echo "FAIL the corpus fails with no bug put back"
    tail -20 "$tmp/clean.txt"
    exit 1
  fi
fi

ran=,
# bug <name> <promises> <file> <perl substitution>: the file with the
# substitution made must build, and be caught: by a test that fails, or
# with fuzz, by FuzzEngines breaking one of promises, a |-separated list,
# or - for none.
bug() {
  local name=$1 promises=$2 file=$tree/$3 expr=$4
  if [ "$mode" = list ]; then
    $fuzzonly && [ "$promises" = - ] || echo "$name"
    return 0
  fi
  [[ -z ${BUGS:-} || ,$BUGS, == *,$name,* ]] || return 0
  ran=$ran$name,
  if [ "$mode" = fuzz ] && [ "$promises" = - ]; then
    echo "skip $name: a test is to find it, not the fuzzer"
    return 0
  fi
  perl -0pe "$expr" "$file" >"$tmp/$name.go"
  if cmp -s "$file" "$tmp/$name.go"; then
    fail "$name: the substitution matched nothing"
    return
  fi
  printf '{"Replace": {"%s": "%s"}}' "$file" "$tmp/$name.go" >"$tmp/overlay.json"
  # FuzzEngines fails with the promises it saw broken, as a quoted list of
  # "Name: how"; any other failure is not a catch.
  local caught='--- FAIL|^panic: test timed out'
  [ "$mode" != fuzz ] || caught="\"($promises): "
  local start=$SECONDS
  if [ "$mode" = fuzz ]; then
    corpus # nothing the last bug's fuzzing found
    # The corpus 20 times, every replay run, so that any one may break the
    # bug's promise; then the fuzzer if they all passed, as it stops at the
    # first input that fails.
    (cd "$tree" && go test -count=20 -run '^FuzzEngines$' -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
    if ! grep -q -- '--- FAIL\|build failed\|setup failed' "$tmp/$name.txt"; then
      (cd "$tree" && go test -run '^$' -fuzz '^FuzzEngines$' -fuzztime "$fuzztime" -overlay "$tmp/overlay.json" .) >>"$tmp/$name.txt" 2>&1
    fi
  else
    # A bug may leave the engines busy while fake time stands still: the test
    # that hangs is caught by the timeout.
    (cd "$tree" && go test -race -count=1 -timeout 2m -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
  fi
  if grep -qE -- "$caught" "$tmp/$name.txt"; then
    echo "ok   $name ($((SECONDS - start)) s)"
    if [ "$mode" = fuzz ]; then
      grep -m1 -oE "\"($promises): ([^\"\\\\]|\\\\.)*\"" "$tmp/$name.txt" | head -3 | sed -E 's/^"/       /; s/"$//'
    else
      sed -n 's/^--- FAIL: \([A-Za-z0-9_]*\).*/\1/p; /^panic: test timed out/,/^$/s/^[[:space:]]*\(Test[A-Za-z0-9_]*\) (.*/\1 (hangs)/p' "$tmp/$name.txt" | sort -u | paste -sd ' ' - | sed 's/^/       /'
    fi
  elif grep -q 'build failed\|setup failed' "$tmp/$name.txt"; then
    fail "$name: does not build"
    cat "$tmp/$name.txt"
  elif grep -q -- '--- FAIL' "$tmp/$name.txt"; then
    fail "$name: failed otherwise"
    grep -m5 -- 'panic\|--- FAIL\|_test.go' "$tmp/$name.txt"
  else
    fail "$name: not caught"
    tail -3 "$tmp/$name.txt"
  fi
}

memory=memory.go
engine=engine.go
define=define.go
machine=machine.go
saga=saga.go
sequence=sequence.go

# I01
# The store takes a save under an epoch not the run's.
bug staleSave Fenced $memory 's/if !ok \|\| have\.Epoch != r\.Epoch \{/if !ok {/'

# I02
# The effect's ctx outlives the lease once renewals fail.
bug keptPastLease OneAtATime $engine 's/\t\t\tif !asked\.Before\(last\) \{\n\t\t\t\tcancel\(ErrLost\)\n/\t\t\tif !asked.Before(last) {\n/'
# The lease is let go before the last renewal has landed.
bug letGoBeforeRenewal - $engine 's/\tcancel\(nil\)\n\trenewing\.Wait\(\)\n/\tcancel(nil)\n/'

# I03
# Run.Key changes between attempts of one visit.
bug keyPerAttempt Keys $define 's/keyPart\.Replace\(r\.State\), r\.Visit\)/keyPart.Replace(r.State), r.Visit+uint64(r.Attempts))/'
# A key's id is not escaped: two visits share a key.
bug keyUnescaped - $define 's/keyPart\.Replace\(r\.ID\)/r.ID/'
# I12
# Permanent(nil) is an error, whose Error panics.
bug permanentNil - $saga 's/\tif err == nil \{\n\t\treturn nil\n\t\}\n\treturn permanent\{err\}/\treturn permanent{err}/'
# The effect's error is read outside the recover.
bug errorUnsafe - $engine 's/\tok, err := safely/\t_, err := safely/; s/\t\tif err != nil \{\n\t\t\tmsg = err\.Error\(\)\n\t\t\}\n\t\treturn true, err/\t\treturn true, err/; s/\tif !ok \{\n\t\tmsg = err\.Error\(\)/\tif err != nil {\n\t\tmsg = err.Error()/'
# A second Fire is tried again, and again.
bug firedRetried - $define 's/\t\treturn Permanent\(ErrFired\)/\t\treturn ErrFired/'
# A signal or the timer moves a run on before its visit's effect has run.
bug signalBeforeEffect AtLeastOnce $engine 's/\t\tentered := pending && r\.Attempts == 0\n/\t\tentered := false\n/'
# What a failing effect wrote to Run.Data is saved.
bug failedSaved Rollback $engine 's/\ts := d\.steps\[st\]\n\tr\.Attempts\+\+/\ts := d.steps[st]\n\tr.Data, _ = proto.Marshal(run.Data)\n\tr.Attempts++/'

# I04
# A signal that comes before the state that takes it is dropped.
bug earlyDropped SignalsOnce $engine 's/\t\tif err == nil \&\& !ok \{\n\t\t\tcontinue\n\t\t\}/\t\tif err == nil \&\& !ok {\n\t\t\tr.consume(i)\n\t\t\treturn true\n\t\t}/'

# I05
# A run let go with a signal it has not seen is not due.
bug letGoUnseen Settled $memory 's/!r\.Wake\.After\(now\) \|\| r\.unseen\(\)/!r.Wake.After(now)/'

# A run whose step is under a limit no more is not due once its engine died.
bug asleepWithNoLimit - $engine 's/r\.Limit, r\.Wake, unsaved = "", now, true/r.Limit, unsaved = "", true/'

# An engine told of a run's wake claims at once, as well as at the wake.
bug wakeClaimsAtOnce - $engine 's/(\t+)(if at := body\.AsTime\(\); at\.Before\(next\) \{)/$1due = true\n$1$2/'
# A run let go with no wake has the engine ask the store at once.
bug zeroWakeAsked - $engine 's/\tcase !at\.IsZero\(\) \&\& time\.Until/\tcase time.Until/'
# A run whose timer has come by the store's clock alone, its backoff over, has
# the engine ask the store over and over until it has by the engine's.
bug earlyAskedAgain - $engine 's/\(!early \|\| r\.RetryAt\.After\(now\)\)/(!early || true)/'
# A full engine waits for its tick when a run's work ends.
bug fullWaitsForTick - $engine 's/\t\t\t\t\tdue = true \/\/ a place came free\n//'

# I06
# A timer the machine takes by an internal transition begins the visit
# again, and fires again.
bug timerTwice - $engine 's/if e, ok := d\.m\.next\(st, t\.ev\); ok && !e\.stay \{/if e, ok := d.m.next(st, t.ev); ok {/'

# I07
# An engine claims a run a newer version has touched.
bug olderClaims - $memory 's/r\.SagaVersion <= version/r.SagaVersion <= version+1/'

# The engine works on a run that a newer version signalled since its claim.
bug olderWorks - $engine 's/\t\tif r\.SagaVersion > d\.version \{/\t\tif false \&\& r.SagaVersion > d.version {/'

# I08
# Sequence does not undo the step that failed.
bug undoSkipsFailed - $sequence 's/On\(stepFailed\)\.To\(back\(i\)\)/On(stepFailed).To(back(i-1))/'
# Sequence's done is an event NewEvent makes.
bug forgedDone - $sequence 's/stepDone   = ownEvent\[Unit\]\("done"\)/stepDone   = NewEvent[Unit]("done")/'

# I09
# Start takes a machine with a state no transition reaches.
bug unreachableTaken - $machine 's/\t\tif !reached\[s\] \{/\t\tif false \&\& !reached[s] {/'
# Start takes a state that no store keeps as text.
bug stateNotText - $define 's/\t\tif !isText\(n\) \{/\t\tif false \&\& !isText(n) {/'
# Start takes an event whose name no store keeps as text.
bug eventNotText - $machine 's/\t\tif !isText\(r\.event\.name\) \{/\t\tif false \&\& !isText(r.event.name) {/'
# Start takes two limits of one name that differ.
bug twoLimitsOfOneName - $engine 's/ok \&\& same != l \{/ok \&\& false \&\& same != l {/'
# Begin writes a run of a saga its engine was not started with.
bug notStartedBegins - $define 's/(Begin\(ctx context\.Context, e \*Engine, id string, data D, opts \.\.\.BeginOption\) \(bool, error\) \{\n)\tif err := d\.started\(e\); err != nil \{\n\t\treturn false, err\n\t\}\n/$1/'

# I10
# A Backoff doubles past what a Duration holds.
bug backoffOverflow - $define 's/\t\tif d > s\.max\/2 \{[^\n]*\n\t\t\treturn s\.max\n\t\t\}\n\t\td \*= 2/\t\td = min(2*d, s.max)/'
# I11
# The engine's inspect map names no run at work.
bug inspectNoRuns - $engine 's/\t\tout\["run "\+run\] = pid\.String\(\)\n/\t\t_, _ = pid, run\n/'

# I13
# A claim takes the runs in the order they were ready, whatever their
# priority.
bug priorityIgnored Order $memory 's/cmp\.Or\(cmp\.Compare\(b\.Priority, a\.Priority\), /cmp.Or(/'
# A run goes behind the others at each state it enters.
bug placeLostByEntering Place $define 's/\tr\.Wake, r\.RetryAt, r\.Deadline = now, /\tr.Since = now\n\tr.Wake, r.RetryAt, r.Deadline = now, /'
# And as its effect fails.
bug placeLostByFailing Place $engine 's/\t\tr\.RetryAt = now\.Add\(s\.wait\(r\.Attempts\)\)\n/\t\tr.RetryAt = now.Add(s.wait(r.Attempts))\n\t\tr.Since = r.RetryAt\n/'

# I14
# A claim gives a slot whether or not one is free.
bug slotsNotCounted Limit $memory 's/\t\t\tcase held\[l\.Name\] >= l\.Slots:\n\t\t\t\tcontinue\n//'
# The slot of an engine that died is never free.
bug slotPastLease Order $memory 's/\t\t\theld\[r\.Limit\]\+\+\n\t\t\tcontinue\n\t\t\}\n/\t\t\theld[r.Limit]++\n\t\t\tcontinue\n\t\t}\n\t\tif r.Owner != "" {\n\t\t\theld[r.Limit]++\n\t\t}\n/'
# A slot whose lease has ended is taken back by a late renewal.
bug slotRenewedLate - $memory 's/ \|\| have\.Limit != "" \&\& !have\.LeaseUntil\.After\(now\) \{/ {/'
# An effect under a limit runs with no slot.
bug effectWithNoSlot Limit $engine 's/ready := pending \&\& r\.Limit == limit \&\& \(limit != "" \|\| /ready := pending \&\& (limit != "" \&\& r.Limit == limit || /; s/if r\.Limit != limit \{/if r.Limit != "" \&\& r.Limit != limit {/'
# A run keeps its slot while it waits to try its effect again.
bug slotHeldInBackoff - $engine 's/\tr\.Limit = "" \/\/ its slot was for this attempt\n//; s/ready := pending \&\& r\.Limit == limit \&\& \(limit != "" \|\| !r\.RetryAt\.After\(now\)\)/ready := pending \&\& r.Limit == limit \&\& !r.RetryAt.After(now)/; s/\t\tdefault: \/\/ it waits/\t\tcase r.Limit != "" \&\& r.RetryAt.After(now):\n\t\t\tselect {\n\t\t\tcase <-ctx.Done():\n\t\t\tcase <-time.After(time.Until(r.RetryAt)):\n\t\t\t}\n\t\tdefault: \/\/ it waits/'
# A signal to a run that waits for a slot waits for one too.
bug signalNeedsSlot - $memory 's/known \&\& !r\.due\(now\) \{/known {/'
# The engine that frees a slot waits for its tick to give it on.
bug slotNotAskedFor - $engine 's/\t\tif ask \{\n\t\t\te\.nudge\(\)\n\t\t\}/\t\t_ = ask/; s/\t\t\tif ask \&\& r\.Limit == "" \{\n\t\t\t\task = false\n\t\t\t\te\.nudge\(\)\n\t\t\t\}\n//'
# A program that knows of no limit goes on with the runs of a saga that came
# under one.
bug olderKeepsItsRuns - $memory 's/\t\tr\.SagaVersion = max\(r\.SagaVersion, version\)\n//'
# And with those it begins.
bug olderBegins - $memory 's/\tkept\.SagaVersion = max\(kept\.SagaVersion, m\.taken\[r\.Saga\]\.floor\)\n//'
# A newer version takes the saga, though its limits are the same; or does not,
# though they are others.
bug sameLimitsTaken - $memory 's/ok \&\& version == at\.version\+1 \&\& maps\.Equal\(states, at\.states\)/ok \&\& version == at.version \&\& maps.Equal(states, at.states)/'
bug otherLimitsKept - $memory 's/version == at\.version\+1 \&\& maps\.Equal\(states, at\.states\)/version == at.version+1/; s/\t"maps"\n/\t"maps"\n/'
# Nor does such a program learn that its runs are left to others.
bug olderNotTold - $define 's/kept\.SagaVersion > d\.version/kept.SagaVersion < d.version/'
# The slot that such a program's effect takes is not counted.
bug olderNotCounted - $memory 's/\t\tif r\.LeaseUntil\.After\(now\) \{\n\t\t\tr\.Limit = cmp\.Or\(r\.Limit, states\[r\.State\]\)\n\t\t\}\n/\t\t_, _ = now, states\n/'
# The slot it holds, of the limit its step was under before, is given again.
bug olderSlotMoved - $memory 's/r\.Limit = cmp\.Or\(r\.Limit, states\[r\.State\]\)/r.Limit = cmp.Or(states[r.State], r.Limit)/'

# I15
# Slots are given with no regard to the limit's Spacing.
bug spacingIgnored Spacing $memory 's/\t\t\tcase wait > 0:/\t\t\tcase false \&\& wait > 0:/'
# The engine asks for a slot that Spacing keeps back at its tick only.
bug againIgnored - $engine 's/\t\t\tif again > 0 \{/\t\t\tif false \&\& again > 0 {/'

[ "$mode" != list ] || exit 0
bugs=${BUGS:-}
for name in ${bugs//,/ }; do
  [[ $ran == *,$name,* ]] || fail "$name: no such bug"
done
[ "$failures" -eq 0 ] && echo "ok: every bug caught" || echo "$failures failed"
[ "$failures" -eq 0 ]
