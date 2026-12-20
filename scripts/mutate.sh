#!/usr/bin/env bash
# Mutation testing of a package with go-mutesting's mutants: the root
# package, or the one PKG names. Each one
# - replaces with a no-op a statement directly in a block or a switch case
#   that is an assignment with = or an operator (+=, ...), an expression (a
#   call, a bare receive), or a ++ or --;
# - empties the body of an if, else or switch case;
# - replaces one operand of && with true, or of || with false;
# - makes a for loop's comparison false, swaps break and continue, or puts a
#   break first in a range loop's body.
# Never removed, so no test is asked for their effect: a defer or go
# statement (cancels), a :=, a send, a return, and any statement directly
# in a select case. go-mutesting's
# arithmetic, number and comparison mutators are off: gremlins, the other
# pass, flips operators.
#
# Each mutant is tested in one of WORKERS copies of the tree, and is
#   killed     the tests failed
#   lived      they passed: a test is missing, or the mutant is equivalent
#   allowed    lived, and ALLOW lists its key
#   notviable  it does not build, even once repaired (see repair), or fails
#              go test's vet: the summary names it, as nothing judged it
#   timeout    the tests ran past TIMEOUT
# The tests run without -race, which would cost more than it finds: a mutant
# whose only effect is a data race lives, and is judged by hand.
#
# Builds go to caches under OUT, never to the user's GOCACHE (or
# GOCACHEPROG). The unmutated run fills a seed cache; each worker starts from
# a copy of it and drops what a mutant added once it is tested. A run holds
# the seed, a copy per worker and one mutant's builds per worker, and
# deletes them all when it ends.
#
# ALLOW lines are "key  why it is equivalent". A key hashes the file's name,
# the lines the mutant changes with two lines around them, and what replaces
# them, before any repair, with no line numbers, so it outlives edits
# elsewhere in the file; a mutant whose hash an earlier one in the file has,
# in line order, gets "-n" appended, n counting from 2.
#
# usage: mutate.sh SRC OUT [file.go ...]
#   SRC      the module's root; its package, or PKG's, is the one mutated, as
#            SRC is when the run starts
#   OUT      for results, summary and diffs/<key>.diff of each mutant that
#            lived or is not viable: outside SRC, and new, empty or an earlier
#            run's, which is deleted first
#   file.go  files of the package to mutate; by default every non-test .go file
# env: PKG (the package's directory under SRC, . by default); TESTS (the
#   packages whose tests judge a mutant, PKG's by default); WORKERS (4); TIMEOUT (five times the unmutated tests' run, and at
#   least 30s, for mutants that run beside each other where the unmutated
#   run had the machine: a mutant that hangs costs this much, and a tenth
#   do); ALLOW (none); SHARD (k/n: test the k-th of
#   every n mutants, so n jobs share a run); MUTESTING (go-mutesting, from
#   go install github.com/avito-tech/go-mutesting/cmd/go-mutesting@v0.0.0-20261002081621-9ce5f731e321)
#
# Prints each survivor ALLOW does not list as file:line and its diff. Exits 1
# if there is one, and 2 if the run could not be made.
set -eEuo pipefail
shopt -s nullglob
exec 3>&2
die() { echo "mutate.sh: $*" >&3; exit 2; }
trap 'exit 2' ERR
trap 'exit 130' INT
trap 'exit 143' TERM
# Each worker runs as its own process group, which a stop ends with its tests.
trap 'for p in $(jobs -p); do kill -- "-$p" 2>/dev/null || true; done; [ -z "${work:-}" ] || rm -rf "$work"/cache*' EXIT
export GOWORK=off

[ $# -ge 2 ] || die "usage: mutate.sh SRC OUT [file.go ...]"
SRC=$(cd "$1" && pwd -P) || die "no directory $1"
if [ -d "$2" ]; then OUT=$(cd "$2" && pwd -P); else
	OUT=$(cd "$(dirname "$2")" && pwd -P) || die "no directory $(dirname "$2")"
	OUT=$OUT/$(basename "$2")
fi
shift 2
case $OUT/ in "$SRC"/*) die "OUT must be outside SRC" ;; esac
case $SRC/ in "$OUT"/*) die "OUT must not hold SRC" ;; esac
if [ -e "$OUT" ] && [ ! -f "$OUT/.mutate" ] && [ -n "$(ls -A "$OUT")" ]; then
	die "OUT ($OUT) holds files, and is not an earlier run's"
fi
WORKERS=${WORKERS:-4}
[[ $WORKERS =~ ^[1-9][0-9]*$ ]] || die "WORKERS must be a positive integer"
TIMEOUT=${TIMEOUT:-}
[ -z "$TIMEOUT" ] || [[ $TIMEOUT =~ ^([0-9]+(ms|s|m|h))+$ ]] || die "TIMEOUT must be a duration, like 45s or 1m30s"
SHARD=${SHARD:-1/1}
[[ $SHARD =~ ^[1-9][0-9]*/[1-9][0-9]*$ ]] && [ "${SHARD%/*}" -le "${SHARD#*/}" ] ||
	die "SHARD must be k/n, 1 <= k <= n"
ALLOW=${ALLOW:-/dev/null}
[ -r "$ALLOW" ] || die "cannot read ALLOW=$ALLOW"
ALLOW=$(cd "$(dirname "$ALLOW")" && pwd -P)/$(basename "$ALLOW")
MUTESTING=${MUTESTING:-go-mutesting}
command -v "$MUTESTING" >/dev/null || die "no $MUTESTING: install it as this script's header says"
SHA1=$(command -v sha1sum || command -v shasum) || die "no sha1sum or shasum"
OFF=(--disable='arithmetic/*' --disable='numbers/*' --disable=expression/comparison)

PKG=${PKG:-.}
PKG=${PKG#./}
PKG=${PKG%/}
PKG=${PKG:-.}
read -r -a TESTS <<<"${TESTS:-./$PKG}"
[ -d "$SRC/$PKG" ] || die "no directory $PKG in $SRC"
files=("${@#./}")
if [ ${#files[@]} -eq 0 ]; then
	for f in "$SRC/$PKG"/*.go; do
		case $f in *_test.go | *.pb.go) ;; *) files+=("${f##*/}") ;; esac
	done
fi
[ ${#files[@]} -gt 0 ] || die "no .go files in $SRC/$PKG"
for f in "${files[@]}"; do
	case $f in */*) die "$f: name a file of the package, with no directory" ;; esac
	[ -f "$SRC/$PKG/$f" ] || die "no file $f in $SRC/$PKG"
done

rm -rf "$OUT"
mkdir -p "$OUT/work" "$OUT/diffs"
: >"$OUT/.mutate"
work=$OUT/work
snap=$work/src

# A snapshot of SRC, which everything after reads. Its unmutated tests must
# pass, or every mutant would count as killed.
cp -R "$SRC" "$snap"
export GOCACHE=$work/cache
unset GOCACHEPROG
(cd "$snap" && go test -count=1 -timeout "${TIMEOUT:-10m}" "${TESTS[@]}" >"$work/base.log" 2>&1) ||
	{ cat "$work/base.log" >&3; die "the tests fail unmutated, or run past TIMEOUT"; }
# go test's "ok <package> 3.96s" is how long the test binary ran, which is
# what -timeout bounds: the longest of TESTS'.
if [ -z "$TIMEOUT" ]; then
	base=$(awk '$1 == "ok" { sub(/s$/, "", $3); if ($3 + 0 > m + 0) m = $3 } END { if (m != "") print m }' "$work/base.log")
	[ -n "$base" ] || { cat "$work/base.log" >&3; die "no test time in the unmutated run's output"; }
	TIMEOUT=$(awk -v b="$base" 'BEGIN { t = int(5 * b + 0.999); print (t < 30 ? 30 : t) "s" }')
fi

# Generate in the snapshot: go-mutesting writes report.json where it runs,
# and resolves the file's imports from there, the standard library's from
# GOROOT: unset, it is that of the Go that built go-mutesting, which may be
# gone. With no exec it only saves each mutant, as file.go.N in a temporary
# folder.
(cd "$snap/$PKG" && GOROOT=$(go env GOROOT) TMPDIR=$work "$MUTESTING" --no-exec --verbose --do-not-remove-tmp-folder \
	"${OFF[@]}" "${files[@]}" >"$work/gen.log" 2>&1) ||
	{ cat "$work/gen.log" >&3; die "go-mutesting failed"; }
gen=("$work"/go-mutesting-*)
[ ${#gen[@]} -eq 1 ] || die "expected one go-mutesting-* folder in $work, found ${#gen[@]}"
mv "${gen[0]}" "$OUT/mutants"
(cd "$GOCACHE" && find . -type f | sort) >"$work/seed"

# hashof FILE MUTANT: a hash of the file's name, the lines of FILE the mutant
# changes with two lines around them, and the lines that replace them. The
# change is what is left once the lines the two share at either end are cut,
# found without diff, whose hunks differ between implementations.
hashof() {
	awk -v f="$1" '
		FNR == NR { a[++na] = $0 ""; next }
		{ b[++nb] = $0 "" }
		END {
			p = 1; while (p <= na && p <= nb && a[p] == b[p]) p++
			s = 0; while (na - s >= p && nb - s >= p && a[na - s] == b[nb - s]) s++
			print f
			for (i = p - 2; i <= na - s + 2; i++) if (i >= 1 && i <= na) print "-" a[i]
			for (i = p; i <= nb - s; i++) print "+" b[i]
		}' "$snap/$PKG/$1" "$2" | "$SHA1" | cut -c1-16
}

# repair FILE MUTANT LOG: mends MUTANT where LOG, its failed build's, says why
# it does not build; fails if that changes nothing. go-mutesting's no-op
# assigns to blanks every name in the code it replaces, not all of them values
# there: a field, written k.ref{}, loses the braces, and a type, a generic
# function or a local of that code becomes 0. What nothing uses any more: a
# variable is used in the true or false that replaced it or before the no-op,
# an import becomes blank, and a label goes. A no-op past the 255 columns the
# compiler counts is split at its commas, for the next build to place.
repair() {
	LC_ALL=C awk -v f="$PKG/$1" '
		# start(l, c) is where the name at column c of l starts.
		function start(l, c) {
			while (c > 1 && substr(l, c - 1, 1) ~ /[A-Za-z0-9_.]/) c--
			return c
		}
		# mend(l, c, why, noop) is l without the error why at column c.
		function mend(l, c, why, noop, head) {
			if (noop) c = start(l, c)
			head = substr(l, 1, c - 1)
			l = substr(l, c)
			if (why ~ /imported .*not used$/) {
				if (!sub(/^[A-Za-z0-9_]+/, "_", l)) l = "_ " l
			} else if (why ~ /^label .*not used$/) {
				sub(/^[^:]*:/, "", l)
			} else if (noop && match(l, /^[A-Za-z0-9_.]+/)) {
				if (why ~ /is not a type$/ && substr(l, RLENGTH + 1, 2) == "{}")
					l = substr(l, 1, RLENGTH) substr(l, RLENGTH + 3)
				else sub(/^[A-Za-z0-9_.]+([{][}])?/, "0", l)
			}
			return head l
		}
		FNR == 1 { file++ }
		file == 1 {
			if (split($0, e, ":") < 3 || e[1] != f) next
			if (e[3] ~ /^[0-9]+$/) {
				why = substr($0, length(e[1] e[2] e[3]) + 5)
				errs[e[2], e[3]] = why
			} else { # past the 255 columns the compiler counts
				why = substr($0, length(e[1] e[2]) + 4)
				wide[e[2]] = 1
			}
			# Of a type switch, the variable comes first.
			if (sub(/^declared and not used: /, "", why) || sub(/ declared and not used$/, "", why))
				uses = uses "_ = " why "; "
			next
		}
		file == 2 { a[++na] = $0 ""; next }
		{ b[++nb] = $0 "" }
		END {
			p = 1; while (p <= na && p <= nb && a[p] == b[p]) p++
			s = 0; while (na - s >= p && nb - s >= p && a[na - s] == b[nb - s]) s++
			for (i = 1; i <= nb; i++) {
				l = b[i]
				if (i >= p && i <= nb - s && l ~ /(^|[ \t])_(, _)* =( |$)/) noop = 1
				for (c = length(l); c > 0; c--) if ((i, c) in errs) l = mend(l, c, errs[i, c], noop)
				if (i == p && uses != "") {
					c = 1; while (c <= length(l) && substr(a[p], c, 1) == substr(l, c, 1)) c++
					c = start(l, c)
					if (match(substr(l, c), /^(true|false)/))
						l = substr(l, 1, c - 1) "func() bool { " uses "return " substr(l, c, RLENGTH) " }()" substr(l, c + RLENGTH)
					else if (match(l, /^[ \t]*_[, ]/))
						l = substr(l, 1, RLENGTH - 2) uses substr(l, RLENGTH - 1)
				}
				if (noop && i in wide) gsub(/, /, ",\n", l)
				print l
				# The list goes on after = or a comma, whatever comment follows.
				sub(/[ \t]*\/\/.*/, "", b[i])
				if (b[i] !~ /[=,]$/ && b[i] != "") noop = 0
			}
		}' "$3" "$snap/$PKG/$1" "$2" >"$3.mended" || die "cannot repair $2"
	! cmp -s "$2" "$3.mended" && mv "$3.mended" "$2"
}

# builds TREE FILE MUTANT LOG: puts MUTANT in TREE and builds its tests,
# repairing it while that changes it.
builds() {
	while :; do
		cp "$3" "$1/$PKG/$2" || die "cannot copy $3"
		if (cd "$1" && go test -count=1 -run '^$' "${TESTS[@]}" >"$4" 2>&1); then return 0; fi
		repair "$2" "$3" "$4" || return 1
	done
}

# Every mutant as "file mutant key line", in line order; a few equal the file
# and are dropped. Then this shard's share of them.
for f in "${files[@]}"; do
	for m in "$OUT/mutants/$f".*; do
		case $m in *.original) continue ;; esac
		line=$({ cmp "$snap/$PKG/$f" "$m" || true; } | awk '{print $NF}')
		[ -n "$line" ] || continue
		key=$(hashof "$f" "$m")
		echo "$f $line ${m##*/} $key"
	done
done | sort -k1,1 -k2,2n -k3,3V |
	awk '{n = ++seen[$4]; print $1, $3, (n > 1 ? $4 "-" n : $4), $2}' >"$OUT/all"
all=$(wc -l <"$OUT/all" | tr -d ' ')
if [ "$all" -eq 0 ]; then
	cat "$work/gen.log" >&3
	die "go-mutesting made no mutants"
fi
awk -v k="${SHARD%/*}" -v n="${SHARD#*/}" '(NR - 1) % n == k - 1' "$OUT/all" >"$OUT/jobs"
total=$(wc -l <"$OUT/jobs" | tr -d ' ')
if [ "$total" -eq 0 ]; then
	rm -rf "$work"
	: >"$OUT/results"
	echo "no mutants in shard $SHARD: the run has $all" | tee "$OUT/summary"
	exit 0
fi
echo "$total of $all mutants of ${#files[@]} files (shard $SHARD), $WORKERS workers, TIMEOUT $TIMEOUT" >&2

# run W: test every WORKERS-th job, from the W-th, in tree W.
run() {
	local tree=$work/tree$1 log=$work/w$1.log f m key line orig status
	cp -R "$snap" "$tree"
	cp -R "$work/cache" "$work/cache$1"
	export GOCACHE=$work/cache$1
	awk -v n="$WORKERS" -v w="$1" 'NR % n == w' "$OUT/jobs" | while read -r f m key line; do
		orig=$snap/$PKG/$f
		if ! builds "$tree" "$f" "$OUT/mutants/$m" "$log"; then
			status=notviable
		elif (cd "$tree" && go test -count=1 -failfast -timeout "$TIMEOUT" "${TESTS[@]}" >"$log" 2>&1); then
			status=lived
			if awk -v k="$key" '$1 == k {found = 1} END {exit !found}' "$ALLOW"; then status=allowed; fi
		elif grep -qE '^panic: test timed out|^\*\*\* Test killed' "$log"; then
			status=timeout
		else
			status=killed
		fi
		cp "$orig" "$tree/$PKG/$f"
		(cd "$GOCACHE" && find . -type f | sort | comm -13 "$work/seed" - | xargs rm -f)
		case $status in lived | allowed | notviable)
			{ echo "# $f:$line $key $m"; diff -U1 "$orig" "$OUT/mutants/$m" | sed '1,2d' || true; } >"$OUT/diffs/$key.diff" ;;
		esac
		echo "$status $f:$line" >&2
		echo "$status $key $f:$line $m"
	done >"$work/w$1.results"
}

# Bash's notices about the workers go to /dev/null; they write to fd 3.
start=$SECONDS
{
	set -m
	for ((w = 0; w < WORKERS; w++)); do run "$w" </dev/null 2>&3 & done
	for p in $(jobs -p); do wait "$p" || die "a worker failed"; done
	set +m
} 2>/dev/null
wall=$((SECONDS - start))

sort -k3,3V "$work"/w*.results >"$OUT/results"
rm -rf "$work"
awk '$1 == "lived" {print $2}' "$OUT/results" | while read -r key; do
	cat "$OUT/diffs/$key.diff"
	echo
done
{
	echo "$total of $all mutants (shard $SHARD) in ${wall}s:"
	awk '{print $1}' "$OUT/results" | sort | uniq -c
	echo "lived by file:"
	awk '$1 == "lived" {sub(/:.*/, "", $3); print $3}' "$OUT/results" | sort | uniq -c | sort -rn
	echo "not judged, as it does not build:"
	awk '$1 == "notviable" {print "  " $3, $2}' "$OUT/results"
} | tee "$OUT/summary"
if grep -q '^lived ' "$OUT/results"; then exit 1; fi
