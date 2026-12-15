#!/usr/bin/env python3
"""Tests for ingest_pipeline_python/helper_scripts/resolve_file_delivery.py.

Stubs the S3 listing and _DELIVERY reads, so it needs no AWS access.
Run: python3 scripts/tests/test-resolve-file-delivery.py
"""

import contextlib
import importlib.util
import io
import os
import shutil
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
HELPERS = HERE.parent.parent / "ingest_pipeline_python" / "helper_scripts"
sys.path.insert(0, str(HELPERS))

spec = importlib.util.spec_from_file_location(
    "resolve_file_delivery", HELPERS / "resolve_file_delivery.py")
rfd = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rfd)
fd = rfd.fd

NOW = "202611"
SNAP = "-ohio-MAP3_1.IndexRecord.jsonl"


def conf(endpoint, hub="ohio"):
    return (f'{hub}.provider = "Ohio"\n'
            f'{hub}.harvest.type = "file"\n'
            + (f'{hub}.harvest.endpoint = "{endpoint}"\n' if endpoint is not None else ""))


class FakeS3:
    """deliveries: (dirs, files) in the hub bucket, or an Exception to raise.
    A file is a name, or (name, upload date YYYYMMDD) when the upload date
    matters (undated names). snapshots: {JSONL snapshot name: _DELIVERY text, or None for no _DELIVERY}.
    ls_error: stderr for a failing jsonl/ listing."""

    def __init__(self, deliveries=((), ()), snapshots=None, ls_error="", cp_error=""):
        self.deliveries = deliveries
        self.snapshots = snapshots or {}
        self.ls_error = ls_error
        self.cp_error = cp_error
        self.calls = []

    def list_s3_root(self, bucket):
        if isinstance(self.deliveries, Exception):
            raise self.deliveries
        dirs, files = self.deliveries
        entries = [(d, None) for d in dirs]
        for f in files:
            entries.append(f if isinstance(f, tuple) else (f, "20200101"))
        return entries

    def s3(self, args):
        self.calls.append(args)
        res = types.SimpleNamespace
        if args[0] == "ls":
            assert args[1].endswith("/jsonl/"), args
            if self.ls_error:
                return res(returncode=1, stdout="", stderr=self.ls_error)
            if not self.snapshots:
                return res(returncode=1, stdout="", stderr="")
            out = "".join(f"                           PRE {n}/\n" for n in self.snapshots)
            return res(returncode=0, stdout=out, stderr="")
        if args[0] == "cp":
            name = args[1].split("/jsonl/")[1].split("/")[0]
            assert args[1].endswith("/_DELIVERY"), args
            if self.cp_error:
                return res(returncode=1, stdout="", stderr=self.cp_error)
            text = self.snapshots.get(name)
            if text is None:
                return res(returncode=1, stdout="",
                           stderr="fatal error: An error occurred (404) when calling the "
                                  "HeadObject operation: Key \"x\" does not exist")
            return res(returncode=0, stdout=text, stderr="")
        raise AssertionError(args)


class ResolveFileDeliveryTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.conf_path = os.path.join(self.tmp, "i3.conf")
        self.out_conf = os.path.join(self.tmp, "out.conf")

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def run_resolver(self, endpoint, s3, env=None, hub="ohio"):
        Path(self.conf_path).write_text(conf(endpoint, hub))
        out, err = io.StringIO(), io.StringIO()
        environ = {k: v for k, v in os.environ.items() if k != "FILE_DELIVERY"}
        environ.update(env or {})
        with mock.patch.object(fd, "list_s3_root", s3.list_s3_root), \
                mock.patch.object(rfd, "_s3", s3.s3), \
                mock.patch.dict(os.environ, environ, clear=True), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = rfd.main(["--hub", hub, "--conf", self.conf_path,
                             "--out-conf", self.out_conf, "--now", NOW])
        kv = dict(line.split("=", 1) for line in out.getvalue().splitlines() if "=" in line)
        return code, kv

    def out_endpoint(self):
        text = Path(self.out_conf).read_text()
        return [l for l in text.splitlines() if ".harvest.endpoint" in l][0]

    # ── current month ────────────────────────────────────────────────────────
    def test_current_month_delivery_is_harvested(self):
        s3 = FakeS3((["2026-11-02/", "2026-09-16/"], []))
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual(code, 0)
        self.assertEqual(kv["RESULT"], "ok")
        self.assertEqual(kv["DELIVERY"], "s3://dpla-hub-ohio/2026-11-02/")
        self.assertEqual(kv["CURRENT_MONTH"], "yes")
        self.assertIn('"s3://dpla-hub-ohio/2026-11-02/"', self.out_endpoint())

    def test_current_month_rerun_is_allowed_even_if_published(self):
        s3 = FakeS3((["2026-11-02/"], []), {
            "20261105_101010" + SNAP: "s3://dpla-hub-ohio/2026-11-02/\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"]), (0, "ok"))

    def test_dated_legacy_endpoint_only_uses_its_bucket(self):
        s3 = FakeS3((["2026-11-02/", "2026-09-16/"], []))
        code, kv = self.run_resolver("s3://dpla-hub-ohio/2026-09-16/", s3)
        self.assertEqual(kv["DELIVERY"], "s3://dpla-hub-ohio/2026-11-02/")

    # ── earlier month: checked against the newest JSONL snapshot ─────────────
    def test_old_delivery_recorded_in_newest_snapshot_fails(self):
        s3 = FakeS3((["2026-09-16/"], []), {
            "20260920_101010" + SNAP: "s3://dpla-hub-ohio/2026-09-16/\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual(code, rfd.EXIT_PUBLISHED)
        self.assertEqual(kv["RESULT"], "published")
        self.assertEqual(kv["LAST_SNAPSHOT"], "20260920_101010" + SNAP)
        self.assertFalse(os.path.exists(self.out_conf))

    def test_old_delivery_not_in_newest_snapshot_continues(self):
        s3 = FakeS3((["2026-10-23/"], []), {
            "20261024_101010" + SNAP: "s3://dpla-hub-ohio/2026-09-16/\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"], kv["CURRENT_MONTH"]), (0, "ok", "no"))

    def test_only_the_newest_snapshot_counts(self):
        # An older snapshot recorded this delivery, but the indexer reads the
        # newest one, which was built from something else.
        s3 = FakeS3((["2026-09-16/"], []), {
            "20260920_101010" + SNAP: "s3://dpla-hub-ohio/2026-09-16/\n",
            "20261001_000000" + SNAP: "s3://dpla-hub-ohio/2026-08-01/\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"]), (0, "ok"))

    def test_no_delivery_marker_snapshot_after_delivery_counts_as_published(self):
        # e.g. nypl: snapshot 20260825 published delivery nypl-20260820.zip
        s3 = FakeS3(([], ["nypl-20260820.zip"]), {
            "20260819_022524-nypl-MAP3_1.IndexRecord.jsonl": None,
            "20260825_161323-nypl-MAP3_1.IndexRecord.jsonl": None})
        code, kv = self.run_resolver("s3://dpla-hub-nypl/", s3, hub="nypl")
        self.assertEqual((code, kv["RESULT"]), (rfd.EXIT_PUBLISHED, "published"))
        self.assertEqual(kv["LAST_SNAPSHOT"], "20260825_161323-nypl-MAP3_1.IndexRecord.jsonl")

    def test_no_delivery_marker_snapshot_before_delivery_continues(self):
        s3 = FakeS3((["2026-10-23/"], []), {"20260920_101010" + SNAP: None})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"]), (0, "ok"))

    def test_old_delivery_with_nothing_published_continues(self):
        s3 = FakeS3((["2026-10-23/"], []))
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"]), (0, "ok"))

    def test_jsonl_listing_error_fails_instead_of_assuming_not_published(self):
        s3 = FakeS3((["2026-09-16/"], []), ls_error="An error occurred (AccessDenied)")
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual(code, rfd.EXIT_USAGE)
        self.assertNotIn("RESULT", kv)
        self.assertFalse(os.path.exists(self.out_conf))

    def test_delivery_marker_read_error_fails_instead_of_falling_back_to_dates(self):
        s3 = FakeS3((["2026-09-16/"], []), {"20260920_101010" + SNAP: None},
                    cp_error="fatal error: An error occurred (403) when calling the "
                             "HeadObject operation: Forbidden")
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual(code, rfd.EXIT_USAGE)
        self.assertNotIn("RESULT", kv)
        self.assertFalse(os.path.exists(self.out_conf))

    def test_force_delivery_skips_the_check(self):
        s3 = FakeS3((["2026-09-16/"], []), {
            "20260920_101010" + SNAP: "s3://dpla-hub-ohio/2026-09-16/\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3,
                                     env={"FILE_DELIVERY": "s3://dpla-hub-ohio/2026-09-16/"})
        self.assertEqual((code, kv["RESULT"]), (0, "ok"))
        self.assertIn('"s3://dpla-hub-ohio/2026-09-16/"', self.out_endpoint())

    # ── undated deliveries: dated by upload, never going backwards ───────────
    FL = "s3://dpla-hub-fl/"
    Q4 = "SSDN-2026-Q4-submission.jsonl"

    def test_undated_file_uploaded_last_is_picked(self):
        s3 = FakeS3(([], [(self.Q4, "20261103"), "SSDN-2026-05-24.jsonl"]))
        code, kv = self.run_resolver(self.FL, s3, hub="florida")
        self.assertEqual((code, kv["RESULT"]), (0, "ok"))
        self.assertEqual(kv["DELIVERY"], self.FL + self.Q4)
        self.assertEqual((kv["DELIVERY_DATE"], kv["CURRENT_MONTH"]), ("20261103", "yes"))

    def test_dated_name_newer_than_undated_upload_wins(self):
        s3 = FakeS3(([], [(self.Q4, "20261001"), "SSDN-2026-11-02.jsonl"]))
        code, kv = self.run_resolver(self.FL, s3, hub="florida")
        self.assertEqual(kv["DELIVERY"], self.FL + "SSDN-2026-11-02.jsonl")

    def test_same_day_dated_name_beats_upload_date(self):
        deliveries, _ = fd.scan_deliveries([("x.jsonl", "20261102"), ("SSDN-2026-11-02.jsonl", "20200101")])
        self.assertEqual(deliveries[0][0], "SSDN-2026-11-02.jsonl")

    def test_undated_folder_is_skipped_and_reported(self):
        s3 = FakeS3((["archive/", "2026-11-02/"], []))
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual(kv["DELIVERY"], "s3://dpla-hub-ohio/2026-11-02/")
        self.assertEqual(kv["SKIPPED"], "archive/")

    def test_only_undated_folders_is_nothing_to_harvest(self):
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", FakeS3((["archive/"], [])))
        self.assertEqual((code, kv["RESULT"], kv["SKIPPED"]), (rfd.EXIT_NONE, "none", "archive/"))

    def test_published_newer_delivery_stops_an_older_pick(self):
        # The snapshot was built from a delivery harvested with FILE_DELIVERY
        # that the search doesn't see (in a subfolder), newer than the pick.
        s3 = FakeS3((["2026-09-16/"], []), {
            "20261020_101010" + SNAP: "s3://dpla-hub-ohio/special/2026-10-01.zip\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"]), (rfd.EXIT_PUBLISHED, "published"))
        self.assertEqual(kv["LAST_DELIVERY"], "s3://dpla-hub-ohio/special/2026-10-01.zip")
        self.assertFalse(os.path.exists(self.out_conf))

    def test_published_newer_delivery_stops_even_in_the_current_month(self):
        s3 = FakeS3((["2026-11-02/"], []), {
            "20261120_101010" + SNAP: "s3://dpla-hub-ohio/special/2026-11-15.zip\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"]), (rfd.EXIT_PUBLISHED, "published"))

    def test_published_undatable_delivery_asks_for_file_delivery(self):
        s3 = FakeS3((["2026-09-16/"], []), {
            "20261020_101010" + SNAP: "s3://dpla-hub-ohio/special/latest.zip\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"]), (rfd.EXIT_NONE, "none"))
        self.assertIn("FILE_DELIVERY", kv["REASON"])
        self.assertFalse(os.path.exists(self.out_conf))

    def test_published_older_delivery_lets_the_newer_one_through(self):
        s3 = FakeS3((["2026-10-23/", "2026-09-16/"], []), {
            "20260920_101010" + SNAP: "s3://dpla-hub-ohio/2026-09-16/\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["DELIVERY"]), (0, "s3://dpla-hub-ohio/2026-10-23/"))

    def test_published_delivery_in_another_bucket_is_ignored(self):
        s3 = FakeS3((["2026-10-23/"], []), {
            "20261024_101010" + SNAP: "s3://old-ohio-bucket/latest.zip\n"})
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"]), (0, "ok"))

    def test_florida_after_publishing_the_q4_file_does_not_go_back_to_may(self):
        # The Q4 file was published; the next run must not pick May again.
        s3 = FakeS3(([], [(self.Q4, "20261103"), "SSDN-2026-05-24.jsonl"]), {
            "20261103_101010-florida-MAP3_1.IndexRecord.jsonl": self.FL + self.Q4 + "\n"})
        code, kv = self.run_resolver(self.FL, s3, hub="florida")
        # Picks the Q4 file again (newest); in its own month that's a rerun.
        self.assertEqual((code, kv["DELIVERY"]), (0, self.FL + self.Q4))

    def test_forced_undated_delivery_is_dated_by_upload(self):
        s3 = FakeS3(([], [(self.Q4, "20261103")]))
        code, kv = self.run_resolver(self.FL, s3, hub="florida",
                                     env={"FILE_DELIVERY": self.FL + self.Q4})
        self.assertEqual((kv["DELIVERY_DATE"], kv["CURRENT_MONTH"]), ("20261103", "yes"))

    def test_forced_delivery_not_in_the_listing_has_unknown_month(self):
        code, kv = self.run_resolver(self.FL, FakeS3(([], [])), hub="florida",
                                     env={"FILE_DELIVERY": self.FL + "sub/latest.zip"})
        self.assertEqual((code, kv["CURRENT_MONTH"]), (0, "unknown"))

    # ── nothing to harvest ───────────────────────────────────────────────────
    def test_empty_bucket_fails(self):
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", FakeS3(([], [])))
        self.assertEqual((code, kv["RESULT"]), (rfd.EXIT_NONE, "none"))
        self.assertIn("no delivery in s3://dpla-hub-ohio/", kv["REASON"])

    def test_unlistable_bucket_fails_with_one_line_reason(self):
        s3 = FakeS3(RuntimeError("aws s3 ls failed:\nAccessDenied\nmore"))
        code, kv = self.run_resolver("s3://dpla-hub-ohio/", s3)
        self.assertEqual((code, kv["RESULT"]), (rfd.EXIT_NONE, "none"))
        self.assertIn("AccessDenied", kv["REASON"])

    def test_missing_endpoint_fails(self):
        code, kv = self.run_resolver(None, FakeS3())
        self.assertEqual((code, kv["RESULT"]), (rfd.EXIT_NONE, "none"))
        self.assertIn("harvest.endpoint is not set", kv["REASON"])

    def test_local_endpoint_is_skipped(self):
        code, kv = self.run_resolver("/mnt/data/ct/originalRecords/", FakeS3(), hub="ct")
        self.assertEqual((code, kv["RESULT"]), (0, "skip"))
        self.assertFalse(os.path.exists(self.out_conf))

    # ── delivery selection ───────────────────────────────────────────────────
    def test_newest_compares_folders_and_files_by_name_date(self):
        s3 = FakeS3((["20240529/"], ["SSDN-2026-11-03.jsonl", "SSDN-2026-05-24.jsonl"]))
        with mock.patch.object(fd, "list_s3_root", s3.list_s3_root):
            self.assertEqual(fd.newest_delivery("b"), ("SSDN-2026-11-03.jsonl", "20261103"))

    def test_mmddyyyy_folder_names(self):
        s3 = FakeS3((["09212026/", "11012026/"], []))
        with mock.patch.object(fd, "list_s3_root", s3.list_s3_root):
            self.assertEqual(fd.newest_delivery("b"), ("11012026/", "20261101"))


if __name__ == "__main__":
    unittest.main()
