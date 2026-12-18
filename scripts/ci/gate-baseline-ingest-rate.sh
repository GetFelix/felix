#!/usr/bin/env bash
# Give a baseline's felix-loadgen the head's `--rate` for the ingest scenario, so
# the paced rf3 cell drives both sides at the same offered load. Run it after
# gate-baseline-fanout-rate.sh, which adds the flag itself. Changes nothing on a
# loadgen whose ingest already takes a rate, and fails if the code it edits is
# not there.
#
#   gate-baseline-ingest-rate.sh <baseline checkout>
set -euo pipefail

base=${1:?baseline checkout}
src=crates/testing/felix-loadgen/src
grep -q 'pub rate: Option<u64>' "$base/$src/scenarios/ingest.rs" && exit 0

perl -0pi -e '
  s{(pub struct IngestOptions \{\n)}{$1    /// Records a second across every publisher; absent, as fast as acks allow.\n    pub rate: Option<u64>,\n} or die "no IngestOptions\n";
  s{(    let batch = common\.batch\.max\(1\);\n)}{$1    let pace = opts.rate.map(|rate| {
        Duration::from_secs_f64((batch * publishers) as f64 / rate.max(1) as f64)
    });\n} or die "no batch\n";
  s{(            let mut last_success = Instant::now\(\);\n            while match deadline \{\n.*?\n            \} \{\n)}{$1                if let Some(pace) = pace {
                    // Scheduled from the start, so a slow ack is made up later.
                    let due = started + pace.mul_f64(batches as f64);
                    if until(deadline, tokio::time::sleep_until(due.into())).await.is_none() {
                        break;
                    }
                }\n}s or die "no ingest loop\n";
' "$base/$src/scenarios/ingest.rs"
perl -0pi -e '
  s{(            stream,\n            options: )ingest,\n}{$1IngestOptions { rate: pubsub_rate, ..ingest },\n} or die "no Ingest construction\n";
' "$base/$src/args.rs"
grep -q 'if let Some(pace) = pace' "$base/$src/scenarios/ingest.rs"
