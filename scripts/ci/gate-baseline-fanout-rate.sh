#!/usr/bin/env bash
# Give a baseline's felix-loadgen the head's `--rate` for the pubsub scenario, so
# the paced fanout cell drives both sides at the same offered load. Copies the
# head's pubsub.rs and teaches the baseline's arguments and scenario enum to
# carry the rate. Changes nothing on a loadgen whose pubsub already takes a
# rate, and fails if the code it edits is not there.
#
#   gate-baseline-fanout-rate.sh <baseline checkout>
set -euo pipefail

base=${1:?baseline checkout}
here=$(cd "$(dirname "$0")/../.." && pwd)
src=crates/testing/felix-loadgen/src
grep -q 'rate: Option<u64>' "$base/$src/scenarios/pubsub.rs" && exit 0

cp "$here/$src/scenarios/pubsub.rs" "$base/$src/scenarios/pubsub.rs"
# A client from before `SubscriptionDropped` never ends a subscription that way,
# so nothing is ever counted as dropped on it.
if ! grep -q 'SubscriptionDropped' "$base/crates/sdk/felix-client/src/lib.rs"; then
  perl -0pi -e '
    s#use felix_client::\{Client, Publisher, SubscriptionDropped\};#use felix_client::{Client, Publisher};# or die "no SubscriptionDropped import\n";
    s#Ok\(Err\(err\)\) => \{\n\s*dropped = err\.chain\(\)[^;]*;#Ok(Err(_)) => {\n                        dropped = false;# or die "no SubscriptionDropped check\n";
  ' "$base/$src/scenarios/pubsub.rs"
fi
perl -0pi -e '
  s{(        via_entry: bool,\n)(    \},\n    Cache \{)}{$1        rate: Option<u64>,\n$2} or die "no Pubsub variant\n";
  s{(            via_entry,\n)(        \} => pubsub::pubsub\(common, stream, \*binary, \*via_entry)\)}{$1            rate,\n$2, *rate)} or die "no pubsub call\n";
' "$base/$src/scenarios.rs"
perl -0pi -e '
  s{(    let mut via_entry = false;\n)}{$1    let mut pubsub_rate: Option<u64> = None;\n} or die "no via_entry\n";
  s{(            "--via-entry" => via_entry = true,\n)}{$1            "--rate" => pubsub_rate = Some(value("--rate")?.parse().context("--rate")?),\n} or die "no --via-entry arm\n";
  s{(            via_entry,\n)(        \},)}{$1            rate: pubsub_rate,\n$2} or die "no Pubsub construction\n";
' "$base/$src/args.rs"
perl -0pi -e 's{(Scenario::Pubsub \{\n        stream: stream.to_string\(\),\n        binary: false,\n        via_entry: false,\n)}{$1        rate: None,\n}' "$base/crates/tools/felixctl/src/bench.rs"
grep -q 'pubsub_rate' "$base/$src/args.rs"
