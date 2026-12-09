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
#   notviable  it does not build, or fails go test's vet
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
# them, with no line numbers, so it outlives edits elsewhere in the file; a
# mutant whose hash an earlier one in the file has, in line order, gets "-n"
# appended, n counting from 2.
#
# usage: mutate.sh SRC OUT [file.go ...]
#   SRC      the module's root; its package, or PKG's, is the one mutated, as
#            SRC is when the run starts
#   OUT      for results, summary and diffs/<key>.diff of each mutant that
#            lived: outside SRC, and new, empty or an earlier run's, which is
#            deleted first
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
# and resolves the file's imports from there. With no exec it only saves each
# mutant, as file.go.N in a temporary folder.
(cd "$snap/$PKG" && TMPDIR=$work "$MUTESTING" --no-exec --verbose --do-not-remove-tmp-folder \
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
		cp "$OUT/mutants/$m" "$tree/$PKG/$f"
		if ! (cd "$tree" && go test -count=1 -run '^$' "${TESTS[@]}" >"$log" 2>&1); then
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
		case $status in lived | allowed)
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
} | tee "$OUT/summary"
if grep -q '^lived ' "$OUT/results"; then exit 1; fi
