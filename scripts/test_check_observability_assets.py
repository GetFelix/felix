"""Tests for what check_observability_assets.py counts as recording a metric.

Run with: python3 -m unittest scripts/test_check_observability_assets.py
"""

import contextlib
import io
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import check_observability_assets as check  # noqa: E402

NAMES = "crates/a/src/names.rs"
CONST = 'pub const LOST: &str = "felix_lost_total";'


def recorded(files: dict[str, str]) -> set[str]:
    return check.recording_files(files)["felix_lost_total"]


class Recorded(unittest.TestCase):
    def test_a_metrics_macro_records_a_literal_or_a_constant(self):
        for call in (
            'metrics::counter!("felix_lost_total").increment(1);',
            'metrics::gauge!(\n    names::LOST,\n    "k" => v\n).set(1.0);',
            "t_histogram!(LOST).record(1.0);",
        ):
            files = {NAMES: CONST, "crates/a/src/lib.rs": call}
            self.assertEqual(recorded(files), {"crates/a/src/lib.rs"}, call)

    def test_a_constant_used_from_another_crate_counts(self):
        files = {NAMES: CONST, "services/b/src/run.rs": "gauge!(a::names::LOST).set(1.0);"}
        self.assertEqual(recorded(files), {"services/b/src/run.rs"})

    def test_a_crates_own_constant_wins_over_anothers(self):
        files = {
            NAMES: CONST,
            "crates/b/src/lib.rs": 'const LOST: &str = "felix_other";\ncounter!(LOST).increment(1);',
        }
        self.assertEqual(recorded(files), set())

    def test_a_function_that_records_by_name_counts(self):
        files = {"crates/a/src/lib.rs": 'QueueBytes::new(\n    LIMIT,\n    0,\n    "felix_lost_total",\n)'}
        self.assertEqual(recorded(files), {"crates/a/src/lib.rs"})

    def test_every_name_passed_to_such_a_function_counts(self):
        call = 'enqueue_with_policy(tx, size(item), "felix_kept_total", "felix_lost_total")'
        after = ';\nlet name = "felix_other_total";'
        found = check.recording_files({"crates/a/src/lib.rs": call + after})
        self.assertEqual(sorted(name for name in found if found[name]), ["felix_kept_total", "felix_lost_total"])

    def test_a_mention_is_not_a_recording(self):
        for mention in (
            "use a::names::LOST;",
            "pub use names::{LOST, OTHER};",
            "// counter!(LOST)",
            "describe_counter!(LOST, \"lost records\");",
            "assert_eq!(name, LOST);",
            'let name = "felix_lost_total";',
        ):
            files = {NAMES: CONST, "crates/a/src/lib.rs": mention}
            self.assertEqual(recorded(files), set(), mention)

    def test_a_metric_only_the_record_log_records_fails(self):
        old = "crates/server/felix-storage/src/disk_log/retention.rs"
        for files, failed in (({old}, 1), ({old, "crates/a/src/lib.rs"}, 0), (set(), 1)):
            check.failures.clear()
            with contextlib.redirect_stdout(io.StringIO()):
                check.check_recorded("rules", ["felix_lost_total > 0"], {"felix_lost_total": files})
            self.assertEqual(len(check.failures), failed, files)
        check.failures.clear()


if __name__ == "__main__":
    unittest.main()
