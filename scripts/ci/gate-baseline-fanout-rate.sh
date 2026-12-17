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
# Test for #3899 only: pace ingest as the head's --rate does, from FELIX_GATE_RATE.
perl -0pi -e '
  s{(            let mut last_success = Instant::now\(\);\n            while match deadline \{\n.*?\n            \} \{\n)}{$1                if let Some(pace) = gate_pace {
                    let due = started + pace.mul_f64(batches as f64);
                    if until(deadline, tokio::time::sleep_until(due.into())).await.is_none() {
                        break;
                    }
                }
}s or die "no ingest loop\n";
  s{(    let batch = common\.batch\.max\(1\);\n)}{$1    let gate_pace = std::env::var("FELIX_GATE_RATE").ok().map(|rate| {
        let rate: f64 = rate.parse().expect("FELIX_GATE_RATE");
        Duration::from_secs_f64(batch as f64 * publishers as f64 / rate)
    });
} or die "no batch\n";
' "$base/$src/scenarios/ingest.rs"
grep -q 'if let Some(pace) = gate_pace' "$base/$src/scenarios/ingest.rs"
