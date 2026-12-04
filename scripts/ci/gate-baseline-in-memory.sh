#!/usr/bin/env bash
# Teach a baseline's `felix-cluster up` the head's --in-memory flag and its
# stream line, so the in-memory gate cells create the same stream on both
# sides. Run after gate-baseline-up-flags.patch. Changes nothing on a harness
# that already has the flag, and fails if the code it edits is not there.
#
#   gate-baseline-in-memory.sh <baseline checkout>
set -euo pipefail

file=${1:?baseline checkout}/crates/testing/felix-cluster/src/bin/felix-cluster/lifecycle.rs
grep -q -- '--in-memory' "$file" && exit 0

perl -0pi -e '
  s{    Ok\(if factor == 1 \{\n        StreamSpec::new\(name, shards\)\n    \} else \{\n        StreamSpec::quorum\(name, shards, factor\)\n    \}\)\n}{    let spec = if factor == 1 {\n        StreamSpec::new(name, shards)\n    } else {\n        StreamSpec::quorum(name, shards, factor)\n    };\n    Ok(if args.iter().any(|arg| arg == "--in-memory") {\n        spec.in_memory()\n    } else {\n        spec\n    })\n} or die "no up_stream to edit\n";
  s{(    let cluster = Cluster::start\(config\)\.await\?;\n)}{    for stream in &config.streams {\n        eprintln!(\n            "stream {}: {} shard(s), replication factor {}, durable: {}",\n            stream.name, stream.shards, stream.replication_factor, stream.durable\n        );\n    }\n$1} or die "no Cluster::start to edit\n";
' "$file"
grep -q -- '--in-memory' "$file"
