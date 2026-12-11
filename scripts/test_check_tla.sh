#!/usr/bin/env bash
# Tests for `scripts/check_tla.sh --affected`, the list of configurations a
# pull request model-checks. Each case commits a change in a scratch repo
# holding this script, ci.yml and stub specs, and compares the list. The last
# cases run the stall watchdog against a stand-in JVM. No TLC.
set -euo pipefail

src="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d "${TMPDIR:-/tmp}/test_check_tla.XXXXXX")"
trap 'rm -rf "$work"' EXIT

git_() { git -C "$work" -c user.name=test -c user.email=test@example.invalid "$@"; }

mkdir -p "$work/scripts" "$work/docs/formal" "$work/.github/workflows"
cp "$src/scripts/check_tla.sh" "$work/scripts/"
cp "$src/.github/workflows/ci.yml" "$work/.github/workflows/"
# The real modules' dependencies, without their bodies.
echo 'EXTENDS Naturals, Sequences, FiniteSets, TLC' >"$work/docs/formal/FelixRaft.tla"
echo 'EXTENDS FelixRaft' >"$work/docs/formal/FelixRaftReads.tla"
printf 'EXTENDS Naturals,\n  FelixRaftReads\n' >"$work/docs/formal/FelixRaftSessions.tla"
echo 'EXTENDS Naturals' >"$work/docs/formal/FelixRaftSwitch.tla"
echo 'CONSTANTS N = 3' >"$work/docs/formal/FelixRaftSwitchLag.cfg"
# A standalone module with a configuration a pull request checks at once
# (20 minutes) and one it leaves to a job of its own (40).
echo 'EXTENDS Naturals' >"$work/docs/formal/FelixRaftWritten.tla"
echo 'CONSTANTS N = 3' >"$work/docs/formal/FelixRaftWritten.cfg"
echo 'CONSTANTS N = 3' >"$work/docs/formal/FelixRaftWrittenReformGate.cfg"
echo '# A formal model' >"$work/docs/formal/README.md"
git_ init -q -b main
git_ add -A
git_ commit -qm base
git_ tag base

failed=0
# Runs one case: commit what the caller changed, list it, compare, reset.
check() {
  local name="$1" expected="$2" got
  shift 2
  git_ add -A
  git_ commit -qm "$name"
  got="$("$work/scripts/check_tla.sh" --affected base "$@" 2>/dev/null)"
  # `# total: ?` skips the total, which follows pr_minutes.
  if grep -qx '# total: ? minutes' <<<"$expected"; then
    expected="$(grep -vx '# total: ? minutes' <<<"$expected")"
    got="$(grep -v '^# total: ' <<<"$got")"
  fi
  # `# shards: ?` likewise, for lists whose size follows the registered set.
  if grep -qx '# shards: ?' <<<"$expected"; then
    expected="$(grep -vx '# shards: ?' <<<"$expected")"
    got="$(grep -v '^# shards: ' <<<"$got")"
  fi
  if [ "$got" != "$expected" ]; then
    echo "FAIL $name"
    diff <(echo "$expected") <(echo "$got") | head -20 || true
    failed=1
  else
    echo "ok   $name"
  fi
  git_ reset -q --hard base
}

# The registered configurations matching a pattern, as a pull request lists
# them, plus the heavier ones named in $2 (changed, so kept).
registered() {
  sed -n '/^expectations=(/,/^)/p' "$src/scripts/check_tla.sh" | grep -oE "^  \"($1) " | tr -d ' "' \
    | awk -v keep=" ${2:-} " 'NR == FNR { w[$1] = $2; next }
        w[$0] == "" || w[$0] <= 10 || index(keep, " " $0 " ")' \
      <(sed -n '/^weights=(/,/^)/p' "$src/scripts/check_tla.sh" | tr -d '"') -
}
# A change that affects every configuration plans about 30 shards, capped at 30.
all_shards() { [[ "$1" =~ ^'# shards: '([0-9]+)$ ]] && [ "${BASH_REMATCH[1]}" -ge 25 ]; }
footer() { printf '# total: %s minutes\n# shards: %s' "$1" "$2"; }

echo 'CONSTANTS N = 4' >"$work/docs/formal/FelixRaftSwitchLag.cfg"
check "cfg only" "FelixRaftSwitchLag
$(footer 3 1)"

# A rename must list the old path too, or the registered name it leaves
# behind is never checked.
git_ mv docs/formal/FelixRaftSwitchLag.cfg docs/formal/FelixRaftSwitchLagRenamed.cfg
check "renamed cfg" "FelixRaftSwitchLag
$(footer 3 1)"

echo 'CONSTANTS N = 2' >"$work/docs/formal/FelixRaftMadeUp.cfg"
check "unregistered cfg" "$(footer 0 0)"

echo 'EXTENDS FelixRaft \* edited' >"$work/docs/formal/FelixRaftReads.tla"
reads="$(registered 'FelixRaftReads[A-Za-z]*|FelixRaftSessions[A-Za-z]*')"
check "module and its dependents" "$reads
$(footer ? 1)"

echo '\* edited' >>"$work/docs/formal/FelixRaft.tla"
git_ add -A
git_ commit -qm shard
bad=""
got="$("$work/scripts/check_tla.sh" --affected base 2>/dev/null)"
for want in FelixRaftReadsNoRound FelixRaftSessionsGroup; do
  if ! grep -qx "$want" <<<"$got"; then echo "FAIL base module: no $want"; bad=1; fi
done
if grep -q '^FelixRaftSwitch' <<<"$got"; then echo "FAIL base module: lists FelixRaftSwitch"; bad=1; fi
if [ -n "$bad" ]; then failed=1; else echo "ok   base module"; fi
git_ reset -q --hard base

# A module change is a change to each of its own configurations, heavy ones
# included: up to 30 minutes in the list, over that in --plan-heavy.
echo '\* edited' >>"$work/docs/formal/FelixRaftWritten.tla"
check "standalone module" "$(registered 'FelixRaftWritten[A-Za-z]*' FelixRaftWrittenReformGate)
$(footer ? ?)"
echo '\* edited' >>"$work/docs/formal/FelixRaftWritten.tla"
git_ add -A
git_ commit -qm heavy
got="$(TLA_CHANGED_BASE=base "$work/scripts/check_tla.sh" --plan-heavy 2>/dev/null)"
if [ "$got" != '[{"cfg":"FelixRaftWritten","timeout":95}]' ]; then
  echo "FAIL standalone module heavy: $got"
  failed=1
else
  echo "ok   standalone module heavy"
fi
git_ reset -q --hard base

sed -i.bak 's/^  "FelixRaftReadsNoRound violates NoStaleRead"$/  "FelixRaftReadsNoRound violates NoStaleGroupCommit"/' "$work/scripts/check_tla.sh"
rm "$work/scripts/check_tla.sh.bak"
check "registration line" "FelixRaftReadsNoRound
$(footer ? 1)"

sed -i.bak 's/^  "FelixRaftSwitchLag 3"$/  "FelixRaftSwitchLag 4"/' "$work/scripts/check_tla.sh"
rm "$work/scripts/check_tla.sh.bak"
check "pr_minutes line" "FelixRaftSwitchLag
$(footer 4 1)"

# A new module's `module_of` line is that module's configurations, not all
# (none here: no registered configuration starts with FelixRaftUnused).
sed -i.bak 's/^    FelixRaft\*) echo FelixRaft ;;$/    FelixRaftUnused*) echo FelixRaftUnused ;;\
&/' "$work/scripts/check_tla.sh"
rm "$work/scripts/check_tla.sh.bak"
check "module_of line added" "$(footer 0 0)"

# A changed mapping lists what the old pattern matched: those configurations
# now check a different module.
sed -i.bak 's/^    FelixRaftSleep\*) echo FelixRaftSleep ;;$/    FelixRaftSleepy*) echo FelixRaftSleep ;;/' \
  "$work/scripts/check_tla.sh"
rm "$work/scripts/check_tla.sh.bak"
check "module_of mapping changed" "$(registered 'FelixRaftSleep[A-Za-z]*')
$(footer ? ?)"

# The default branch is not a mapping of one pattern: it is all of them.
sed -i.bak 's/^    \*) echo "no module for configuration $1" >&2; exit 1 ;;$/    *) echo FelixRaft ;;/' "$work/scripts/check_tla.sh"
rm "$work/scripts/check_tla.sh.bak"
git_ add -A
git_ commit -qm default
if ! all_shards "$("$work/scripts/check_tla.sh" --affected base 2>/dev/null | tail -1)"; then
  echo "FAIL module_of default branch"
  failed=1
else
  echo "ok   module_of default branch"
fi
git_ reset -q --hard base

sed -i.bak 's/^# Each configuration and what it must do\./# What each configuration must do./' "$work/scripts/check_tla.sh"
rm "$work/scripts/check_tla.sh.bak"
check "comment in the runner" "$(footer 0 0)"

sed -i.bak 's/^SPEC_DIR="docs\/formal"$/SPEC_DIR=docs\/formal/' "$work/scripts/check_tla.sh"
rm "$work/scripts/check_tla.sh.bak"
git_ add -A
git_ commit -qm runner
got="$("$work/scripts/check_tla.sh" --affected base 2>/dev/null)"
if ! all_shards "$(tail -1 <<<"$got")" || ! grep -qx FelixRaftSwitchLag <<<"$got"; then
  echo "FAIL runner logic: $(tail -2 <<<"$got" | tr '\n' ' ')"
  failed=1
else
  echo "ok   runner logic"
fi
git_ reset -q --hard base

sed -i.bak 's/^    name: TLA+ model (\${{ matrix.cfg }})$/    name: TLA+ heavy model (${{ matrix.cfg }})/' "$work/.github/workflows/ci.yml"
rm "$work/.github/workflows/ci.yml.bak"
git_ add -A
git_ commit -qm workflow
if ! all_shards "$("$work/scripts/check_tla.sh" --affected base 2>/dev/null | tail -1)"; then
  echo "FAIL formal job in ci.yml"
  failed=1
else
  echo "ok   formal job in ci.yml"
fi
git_ reset -q --hard base

awk '/^  fuzz:$/ { f = 1 } f && /timeout-minutes:/ && !done { sub(/[0-9]+/, "99"); done = 1 } { print }' \
  "$work/.github/workflows/ci.yml" >"$work/ci.yml.new"
mv "$work/ci.yml.new" "$work/.github/workflows/ci.yml"
check "other job in ci.yml" "$(footer 0 0)"

echo 'More prose.' >>"$work/docs/formal/README.md"
check "README only" "$(footer 0 0)"

# The stall watchdog, against a stand-in JVM that prints TLC's progress lines.
# FAKE_TLC=stuck repeats one count with states queued, as a hung TLC does;
# FAKE_TLC=slow finds a new state on every line and then finishes.
mkdir -p "$work/bin" "$work/target/tla"
touch "$work/target/tla/tla2tools-v1.7.4.jar"
cat >"$work/bin/java" <<'JAVA'
#!/usr/bin/env bash
if [ "${1:-}" = -version ]; then exit 0; fi
for i in 1 2 3 4 5 6 7 8 9 10 11 12; do
  n=$i
  if [ "$FAKE_TLC" = stuck ]; then n=1; fi
  echo "Progress($i) at now: $((n * 10)) states generated (0 s/min), $n distinct states found (0 ds/min), 3 states left on queue."
  sleep 0.5
done
echo "Model checking completed. No error has been found."
echo "Finished in 6s at (now)"
JAVA
printf '#!/usr/bin/env bash\necho "thread dump of $1: $2"\n' >"$work/bin/jcmd"
chmod +x "$work/bin/java" "$work/bin/jcmd"
echo 'EXTENDS Naturals' >"$work/docs/formal/Stub.tla"
echo 'CONSTANTS N = 1' >"$work/docs/formal/Stub.cfg"
watchdog() {
  local name="$1" fake="$2" want="$3" got status=0
  got="$(cd "$work" && FAKE_TLC="$fake" TLC_STALL_SECONDS=2 TLC_STALL_POLL=1 PATH="$work/bin:$PATH" \
    scripts/check_tla.sh Stub 2>&1)" || status=$?
  if [ "$want" = stalls ] && [ "$status" -ne 0 ] && grep -q "TLC stopped making progress" <<<"$got" \
    && grep -q "thread dump of [0-9]*: Thread.print" <<<"$got"; then
    echo "ok   $name"
  elif [ "$want" = passes ] && [ "$status" -eq 0 ]; then
    echo "ok   $name"
  else
    echo "FAIL $name (exit $status)"
    tail -20 <<<"$got"
    failed=1
  fi
}
watchdog "a stuck TLC is dumped and failed" stuck stalls
watchdog "a TLC still finding states is left to finish" slow passes

if [ "$failed" -ne 0 ]; then
  echo "check_tla.sh --affected tests failed"
  exit 1
fi
echo "check_tla.sh --affected tests passed"
