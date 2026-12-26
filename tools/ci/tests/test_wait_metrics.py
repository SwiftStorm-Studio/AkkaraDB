import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "summarize_wait_metrics.py"


class WaitMetricsTest(unittest.TestCase):
    def test_aggregates_sites_and_test_wall_time(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            metrics = root / "metrics" / "cluster_test"
            metrics.mkdir(parents=True)
            header = "kind\tfile\tline\tcalls\tpolls\telapsed_us\tsleep_us\tmax_us\ttimeouts\taborted\tbudget_ms\n"
            (metrics / "one.tsv").write_text(header + "waitUntil\tfixture.cpp\t42\t2\t5\t1000000\t800000\t700000\t1\t0\t5000\n")
            (metrics / "two.tsv").write_text(header + "waitUntil\tfixture.cpp\t42\t1\t3\t500000\t400000\t500000\t0\t1\t30000\n")
            junit = root / "ctest.xml"
            junit.write_text('<testsuite><testcase name="cluster_test" time="2.5"/></testsuite>')
            output = root / "summary.md"
            env = os.environ.copy()
            env.pop("GITHUB_STEP_SUMMARY", None)
            subprocess.run([sys.executable, "-B", str(SCRIPT), str(root / "metrics"), str(junit), str(output)],
                           check=True, stdout=subprocess.DEVNULL, env=env)
            report = output.read_text(encoding="utf-8")
            self.assertIn("| cluster_test | 2.50 | 1.50 | 1.20 | 3 | 8 | 1 | 1 |", report)
            self.assertIn("| waitUntil | fixture.cpp:42 | 1.50 | 1.20 | 0.70 | 30.00 | 3 | 1 |", report)

    def test_missing_samples_are_reported(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "summary.md"
            env = os.environ.copy()
            env.pop("GITHUB_STEP_SUMMARY", None)
            subprocess.run([sys.executable, "-B", str(SCRIPT), str(root / "missing"), str(root / "missing.xml"), str(output)],
                           check=True, stdout=subprocess.DEVNULL, env=env)
            self.assertIn("No wait samples", output.read_text(encoding="utf-8"))

    def test_rejects_doctype_in_ctest_results(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            junit = root / "ctest.xml"
            junit.write_text("<!DOCTYPE testsuite><testsuite/>", encoding="utf-8")
            result = subprocess.run(
                [sys.executable, "-B", str(SCRIPT), str(root / "metrics"), str(junit), str(root / "summary.md")],
                capture_output=True, text=True)
            self.assertEqual(result.returncode, 1)
            self.assertIn("DOCTYPE is not supported", result.stderr)


if __name__ == "__main__":
    unittest.main()
