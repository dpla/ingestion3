#!/usr/bin/env python3
"""Tests for --delivery, the hold-back flags and the harvest.type lookup in
ingest_pipeline_python/3_launch_ingest.py.

Stubs S3 and never calls SSM, so it needs no AWS access.
Run: python3 scripts/tests/test-launch-ingest-delivery.py
"""

import contextlib
import importlib.util
import io
import json
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
PKG = HERE.parent.parent / "ingest_pipeline_python"
sys.path.insert(0, str(PKG))

spec = importlib.util.spec_from_file_location("launch_ingest", PKG / "3_launch_ingest.py")
li = importlib.util.module_from_spec(spec)
spec.loader.exec_module(li)

Q4 = "s3://dpla-hub-fl/SSDN-2026-Q4-submission.jsonl"


def run_main(*argv):
    """Run main() with argv; return (exit message or None, stdout)."""
    out = io.StringIO()
    with mock.patch.object(sys, "argv", ["3_launch_ingest.py", *argv]), \
            mock.patch.object(li, "get_harvest_type", return_value="file"), \
            mock.patch.object(li, "lookup_hub_in_conf", return_value=("s3://dpla-hub-fl/", None)), \
            mock.patch.object(li.subprocess, "run", side_effect=AssertionError("no SSM in tests")), \
            contextlib.redirect_stdout(out):
        try:
            li.main()
        except SystemExit as e:
            return str(e.code), out.getvalue()
    return None, out.getvalue()


class DeliveryArgTest(unittest.TestCase):
    def test_rejects_non_s3_uri(self):
        msg, _ = run_main("florida", "--delivery", "dpla-hub-fl/x.jsonl", "--non-interactive")
        self.assertIn("must be an s3://bucket/path", msg)

    def test_rejects_shell_characters(self):
        msg, _ = run_main("florida", "--delivery", "s3://dpla-hub-fl/a$(id).jsonl",
                          "--non-interactive")
        self.assertIn("must be an s3://bucket/path", msg)

    def test_rejects_resume_from(self):
        msg, _ = run_main("florida", "--delivery", Q4, "--resume-from", "jsonl",
                          "--non-interactive")
        self.assertIn("can't be combined", msg)

    def test_rejects_non_file_hub(self):
        with mock.patch.object(li, "get_harvest_type", return_value="localoai"):
            out = io.StringIO()
            with mock.patch.object(sys, "argv", ["x", "bpl", "--delivery", Q4, "--non-interactive"]), \
                    contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as cm:
                li.main()
        self.assertIn("only for file hubs", str(cm.exception.code))


class PreflightTest(unittest.TestCase):
    def test_named_delivery_found(self):
        out = io.StringIO()
        with mock.patch.object(li, "aws_s3_ls", return_value="2026-12-01 13:33:10 1 SSDN-2026-Q4-submission.jsonl\n"), \
                mock.patch.object(li, "list_deliveries", side_effect=AssertionError("no search")), \
                contextlib.redirect_stdout(out):
            li.file_hub_preflight("florida", "dpla-hub-fl", non_interactive=True, delivery=Q4)
        self.assertIn("delivery you named", out.getvalue())
        self.assertIn(Q4, out.getvalue())

    def test_preview_shows_undated_upload_as_newest(self):
        listing = [("SSDN-2026-Q4-submission.jsonl", "20261201"),
                   ("SSDN-2026-05-24.jsonl", "20260524"), ("archive/", None)]
        out = io.StringIO()
        with mock.patch.object(li.fd, "list_s3_root", return_value=listing), \
                contextlib.redirect_stdout(out):
            li.file_hub_preflight("florida", "dpla-hub-fl", non_interactive=True)
        text = out.getvalue()
        self.assertIn(f"The harvest will read the newest delivery:\n    {Q4}", text)
        self.assertIn("(uploaded; no date in name)", text)
        self.assertIn("Undated folders (not treated as deliveries): archive/", text)

    def test_named_delivery_missing(self):
        with mock.patch.object(li, "aws_s3_ls", return_value=""), \
                contextlib.redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as cm:
            li.file_hub_preflight("florida", "dpla-hub-fl", non_interactive=True, delivery=Q4)
        self.assertIn("Not found in S3", str(cm.exception.code))


class DeliveryProblemTest(unittest.TestCase):
    FILE_LS = "2026-12-01 13:33:10  486752155 SSDN-2026-Q4-submission.jsonl\n"

    def test_exact_file_is_ok(self):
        self.assertEqual(li.delivery_problem(Q4, self.FILE_LS), "")

    def test_similarly_prefixed_file_does_not_count(self):
        ls = "2026-12-01 13:33:10  1 SSDN-2026-Q4-submission.jsonl.bak\n"
        self.assertIn("Not found", li.delivery_problem(Q4, ls))

    def test_folder_with_children_is_ok(self):
        ls = "2026-11-02 10:00:00  12 part-0001.xml\n"
        self.assertEqual(li.delivery_problem("s3://dpla-hub-ohio/2026-11-02/", ls), "")

    def test_empty_folder_is_rejected(self):
        self.assertIn("Not found", li.delivery_problem("s3://dpla-hub-ohio/2026-11-02/", ""))

    def test_folder_without_slash_asks_for_one(self):
        ls = "                           PRE 2026-11-02/\n"
        msg = li.delivery_problem("s3://dpla-hub-ohio/2026-11-02", ls)
        self.assertIn("trailing slash", msg)


class LaunchCommandTest(unittest.TestCase):
    def test_passes_file_delivery_through_env(self):
        cmd = li.build_launch_command("florida", "", delivery=Q4)
        self.assertIn(f"nohup env FILE_DELIVERY={Q4} bash ", cmd)
        self.assertIn("/ingest.sh florida >", cmd)

    def test_both_env_vars(self):
        cmd = li.build_launch_command("florida", " --skip-email", gha_actor="someone", delivery=Q4)
        self.assertIn(f"nohup env GHA_ACTOR=someone FILE_DELIVERY={Q4} bash ", cmd)
        self.assertIn("/ingest.sh florida --skip-email >", cmd)

    def test_no_env_without_either(self):
        cmd = li.build_launch_command("bpl", "")
        self.assertIn("nohup bash ", cmd)
        self.assertNotIn("env ", cmd)


class HoldBackTest(unittest.TestCase):
    def launched(self, *argv):
        """The command main() sends to the box."""
        sent = []

        def fake_run(cmd, **kw):
            sent.append(cmd)
            out = "cmd-1" if "send-command" in cmd else "Success\t\t"
            return subprocess.CompletedProcess(cmd, 0, stdout=out, stderr="")

        with mock.patch.object(sys, "argv", ["x", "bpl", "--non-interactive", *argv]), \
                mock.patch.object(li, "get_harvest_type", return_value="localoai"), \
                mock.patch.object(li.subprocess, "run", side_effect=fake_run), \
                mock.patch.object(li.time, "sleep"), \
                mock.patch.object(li, "confirm_ingest_running"), \
                contextlib.redirect_stdout(io.StringIO()):
            li.main()
        return json.loads(sent[0][sent[0].index("--parameters") + 1])["commands"][0]

    def test_flags_reach_ingest_sh(self):
        cmd = self.launched("--skip-s3-sync", "--skip-email")
        self.assertIn("/ingest.sh bpl --skip-email --skip-s3-sync >", cmd)

    def test_off_by_default(self):
        self.assertIn("/ingest.sh bpl >", self.launched())


class HarvestTypeTest(unittest.TestCase):
    def lookup(self, answer, fallback=(None, "api"), ci=True):
        out = io.StringIO()
        with mock.patch.object(li, "ssm_run", return_value=answer), \
                mock.patch.object(li, "lookup_hub_in_conf", return_value=fallback), \
                mock.patch.dict(li.os.environ, {"GITHUB_ACTIONS": "true" if ci else ""}), \
                contextlib.redirect_stdout(out):
            return li.get_harvest_type("getty"), out.getvalue()

    def test_reads_the_box(self):
        self.assertEqual(self.lookup('getty.harvest.type="api"\nCONF_READ'), ("api", ""))

    def test_no_answer_warns(self):
        harvest_type, text = self.lookup("")
        self.assertEqual(harvest_type, "api")
        self.assertIn("::warning title=3_launch_ingest.py::Couldn't read getty", text)

    def test_hub_missing_on_the_box_warns(self):
        self.assertIn("The box's i3.conf has no harvest.type for getty", self.lookup("CONF_READ")[1])

    def test_no_annotation_outside_github(self):
        text = self.lookup("", ci=False)[1]
        self.assertIn("Warning:", text)
        self.assertNotIn("::warning", text)

    def test_default_timeout_is_one_ssm_accepts(self):
        sent = []

        def fake_run(cmd, **kw):
            sent.append(cmd)
            return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="stop here")

        with mock.patch.object(li.subprocess, "run", side_effect=fake_run), \
                contextlib.redirect_stderr(io.StringIO()):
            li.ssm_run("true")
        self.assertGreaterEqual(int(sent[0][sent[0].index("--timeout-seconds") + 1]), 30)


if __name__ == "__main__":
    unittest.main()
