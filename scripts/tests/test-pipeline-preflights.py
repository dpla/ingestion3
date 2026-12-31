#!/usr/bin/env python3
"""Tests for the preflight and safety checks in the ingest_pipeline_python scripts:
2_preflight.py, 4_launch_indexer.py, 5_post_indexer.py and
helper_scripts/run_monthly_batch.py.

Stubs AWS, SSM and Elasticsearch, so it needs no access to any of them.
Run: python3 scripts/tests/test-pipeline-preflights.py
"""

import contextlib
import http.client
import http.server
import importlib.util
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import types
import unittest
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
PKG = HERE.parent.parent / "ingest_pipeline_python"
sys.path.insert(0, str(PKG))
sys.path.insert(0, str(PKG / "helper_scripts"))


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


pf = load("preflight", PKG / "2_preflight.py")
idx = load("launch_indexer", PKG / "4_launch_indexer.py")
post = load("post_indexer", PKG / "5_post_indexer.py")
si = load("launch_smithsonian", PKG / "special_cases" / "smithsonian" / "launch_smithsonian.py")
va = load("virginias_download", PKG / "special_cases" / "virginias" / "virginias_download.py")
box = load("cleanup_box", PKG / "helper_scripts" / "cleanup_box.py")
batch = load("run_monthly_batch", PKG / "helper_scripts" / "run_monthly_batch.py")


def quiet():
    return contextlib.redirect_stdout(io.StringIO())


def completed(rc=0, out="", err=""):
    return subprocess.CompletedProcess([], rc, stdout=out, stderr=err)


# ---------- shared pieces ----------

class S3PrefixTest(unittest.TestCase):
    def test_aliases_match_common_sh(self):
        common = (HERE.parent / "common.sh").read_text()
        block = common[common.index("resolve_s3_prefix() {"):]
        block = block[:block.index("\n}\n")]
        shell = dict(re.findall(r"^\s*([a-z0-9_-]+)\) echo \"([a-z0-9_-]+)\"", block, re.M))
        self.assertEqual(pf.S3_PREFIX_ALIASES, shell)

    def test_unaliased_hub_is_its_own_prefix(self):
        self.assertEqual(pf.s3_prefix("florida"), "florida")
        self.assertEqual(pf.s3_prefix("tn"), "tennessee")


class PipelineProcsPatternTest(unittest.TestCase):
    PATTERN = re.search(r"-af '(.*)';", pf.PIPELINE_PROCS_CMD).group(1)

    def matches(self, cmdline):
        return re.search(self.PATTERN, cmdline) is not None

    def test_pipeline_processes_match(self):
        for cmd in (
            "bash /home/ec2-user/ingestion3/scripts/ingest.sh florida",
            "/usr/bin/bash /home/ec2-user/ingestion3/scripts/harvest/nara-ingest.sh --month=202601",
            "bash scripts/remap.sh nara",
            "bash /home/ec2-user/ingestion3/scripts/s3-sync.sh njde jsonl/x",
            "bash /home/ec2-user/monthly-batch-AbC123.sh",
            "bash scripts/cleanup-box.sh auto --keep 2",
            "java -Xmx8g -cp /x/ingestion3-assembly.jar dpla.ingestion3.entries.ingest.HarvestEntry --name=bpl",
            "java -cp a.jar dpla.ingestion3.utils.NaraMergeUtil a b c",
        ):
            self.assertTrue(self.matches(cmd), cmd)

    def test_pgrep_errors_fail_instead_of_reading_as_idle(self):
        script = pf.PIPELINE_PROCS_CMD.replace("pgrep -u ec2-user", "pgrep -u no_such_user_zz9")
        r = subprocess.run(["bash", "-c", script], capture_output=True, text=True)
        self.assertNotEqual(r.returncode, 0)
        self.assertIn("pgrep failed", r.stderr)

    def test_no_match_is_idle(self):
        # The same exit handling after a pgrep that matches nothing. "[z]" keeps
        # the pattern from matching this bash -c's own command line on Linux.
        tail = pf.PIPELINE_PROCS_CMD.split("'; ", 1)[1]
        r = subprocess.run(["bash", "-c", f"pgrep -f 'no-such-process-[z]z9xq'; {tail}"],
                           capture_output=True, text=True)
        self.assertEqual((r.returncode, r.stdout), (0, ""))

    def test_other_processes_dont(self):
        for cmd in (
            "bash -l",
            "python3 scripts/generate_hub_stats.py",
            "bash /home/ec2-user/ingestion3/scripts/status/ingest-status.sh",
            "vim scripts/ingest.sh",
            "pgrep -u ec2-user -af something",
        ):
            self.assertFalse(self.matches(cmd), cmd)


# ---------- helper_scripts/cleanup_box.py ----------

class CleanupBoxTest(unittest.TestCase):
    LIST = ("2097152\trun\tohio\tnewest-here,in-s3,published\tDec 4 10:00\t/home/ec2-user/data/ohio/jsonl/r1\n"
            "1048576\tother\t-\t-\tDec 1 2025\t/home/ec2-user/data/fixing\n")
    PLAN = "WOULD DELETE\t1048576\t/home/ec2-user/data/ohio/harvest/r0\tin S3\n"

    def run_main(self, argv, answers, box_out):
        """Returns (printed text, args of the background delete or None)."""
        out, deletes = io.StringIO(), []

        def background(*args, **kwargs):
            deletes.append(args + (("only", kwargs["only"]) if "only" in kwargs else ()))
            return 0, "DELETED\t1\t/x\tin S3\n"
        with mock.patch.object(box, "run_box", side_effect=lambda *a: (0, box_out.get(a[0], ""))), \
                mock.patch.object(box, "run_box_in_background", background), \
                mock.patch.object(box, "disk", return_value="1G free"), \
                mock.patch("builtins.input", side_effect=answers), contextlib.redirect_stdout(out):
            box.main(argv)
        return out.getvalue(), (deletes or [None])[0]

    def test_picks(self):
        self.assertEqual(box.parse_picks("1, 3-5 3", 6), [1, 3, 4, 5])
        for bad in ("0", "7", "5-3", "x", "-1", "2-9"):
            with self.assertRaises(ValueError, msg=bad):
                box.parse_picks(bad, 6)

    def test_manual_deletes_only_the_picked_paths(self):
        out, deleted = self.run_main(["--manual"], ["9", "2", "delete"], {"list": self.LIST})
        self.assertEqual(deleted, ("delete", "/home/ec2-user/data/fixing"))
        self.assertIn("isn't on the list", out)
        self.assertIn("may be the only copy", out)
        self.assertNotIn("doesn't unpublish", out)

    def test_manual_says_deleting_a_published_run_does_not_unpublish_it(self):
        out, _ = self.run_main(["--manual", "--hub", "ohio"], ["1", ""], {"list": self.LIST})
        self.assertIn("doesn't unpublish", out)
        self.assertNotIn("may be the only copy", out)

    def test_nothing_is_deleted_without_typing_delete(self):
        for argv, answers in ((["--manual"], [""]), (["--manual"], ["1", "y"]), (["--auto"], ["yes"])):
            _, deleted = self.run_main(argv, answers, {"list": self.LIST, "auto": self.PLAN})
            self.assertIsNone(deleted, (argv, answers))

    def test_auto_shows_the_plan_and_passes_keep(self):
        out, deleted = self.run_main(["--auto", "--keep", "1"], ["delete"], {"list": self.LIST, "auto": self.PLAN})
        self.assertIn("1.0 GB  ohio/harvest/r0  (in S3)", out)
        self.assertEqual(deleted, ("auto", "--keep", 1, "only", ["/home/ec2-user/data/ohio/harvest/r0"]))

    def background(self, script, **kwargs):
        """run_box_in_background against a real shell and a stand-in box script."""
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(f"{d}/scripts")
            os.makedirs(f"{d}/bin")
            Path(d, "scripts/cleanup-box.sh").write_text(script)
            Path(d, "bin/setsid").write_text('#!/bin/sh\nexec "$@"\n')  # not on macOS
            os.chmod(f"{d}/bin/setsid", 0o755)
            env = dict(os.environ, PATH=f"{d}/bin:{os.environ['PATH']}")
            if kwargs.pop("no_logs", False):
                Path(d, "logs").write_text("")  # a file, so logs/ can't be made

            def shell(cmd, timeout_seconds=0):
                return subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, env=env).stdout
            with mock.patch.object(box, "REPO_PATH", d), mock.patch.object(box, "ssm_run", shell), quiet():
                try:
                    return box.run_box_in_background("auto", poll_seconds=0.2, **kwargs)
                finally:
                    self.ran = os.path.exists(f"{d}/ran")

    def test_background_delete_passes_the_confirmed_list_and_exit_code(self):
        rc, out = self.background('printf "[%s]\\n" "$@"; sleep 0.5; exit 3\n', only=["/a/r1", "/a/r2"])
        self.assertEqual((rc, out), (3, "[auto]\n[--only]\n[/a/r1\n/a/r2]\n"))

    def test_background_delete_that_dies_is_reported_as_unknown(self):
        with self.assertRaisesRegex(RuntimeError, "without reporting a result"):
            self.background("kill -9 $PPID\n")

    def test_background_delete_does_not_start_if_it_cannot_log(self):
        with self.assertRaisesRegex(RuntimeError, "Nothing was deleted"):
            self.background("touch ran\n", no_logs=True)
        self.assertFalse(self.ran)

    def test_mode_is_required_and_flags_must_match_it(self):
        for argv in ([], ["--auto", "--manual"], ["--auto", "--hub", "x"], ["--manual", "--keep", "1"], ["--auto", "--keep", "0"]):
            with self.assertRaises(SystemExit, msg=argv), contextlib.redirect_stderr(io.StringIO()):
                box.main(argv)

    def test_run_box_round_trip_through_a_real_shell(self):
        with tempfile.TemporaryDirectory() as d:
            os.mkdir(f"{d}/scripts")
            Path(d, "scripts/cleanup-box.sh").write_text('printf "%s\\n" "$@"; seq 1 9000; exit 3\n')

            def shell(cmd, timeout_seconds=0):
                return "login banner\n" + subprocess.run(["bash", "-c", cmd], capture_output=True, text=True).stdout
            with mock.patch.object(box, "REPO_PATH", d), mock.patch.object(box, "ssm_run", shell):
                rc, out = box.run_box("list", "a b'$x")
        self.assertEqual(rc, 3)
        self.assertEqual(out.splitlines()[:2], ["list", "a b'$x"])
        self.assertEqual(out.splitlines()[-1], "9000")


# ---------- 2_preflight.py ----------

class RepoResetGuardTest(unittest.TestCase):
    BEHIND = ("--- BRANCH ---\nmain\n--- LOCAL ---\nabc x\n--- REMOTE ---\ndef y\n"
              "--- DIFF ---\n0\t3\n")

    def test_behind_and_busy_does_not_reset(self):
        calls = []

        def fake_ssm(cmd, **kw):
            calls.append(cmd)
            if cmd.startswith("cd ") and "rev-list" in cmd:
                return self.BEHIND
            if cmd == pf.PIPELINE_PROCS_CMD:
                return "123 bash /home/ec2-user/ingestion3/scripts/ingest.sh florida"
            raise AssertionError(f"unexpected command: {cmd}")

        with mock.patch.object(pf, "ssm_run", side_effect=fake_ssm), quiet():
            self.assertFalse(pf.check_repo_sync(pf.INGEST_REPO, auto_reset=True))
        self.assertFalse(any("reset --hard" in c for c in calls))

    def test_behind_and_idle_resets(self):
        calls = []

        def fake_ssm(cmd, **kw):
            calls.append(cmd)
            if "rev-list" in cmd:
                return self.BEHIND
            if cmd == pf.PIPELINE_PROCS_CMD:
                return ""
            return "def y"

        with mock.patch.object(pf, "ssm_run", side_effect=fake_ssm), quiet():
            self.assertTrue(pf.check_repo_sync(pf.INGEST_REPO, auto_reset=True))
        self.assertTrue(any("reset --hard origin/main" in c for c in calls))

    def test_stale_jar_not_rebuilt_while_busy(self):
        def fake_ssm(cmd, **kw):
            if cmd == pf.PIPELINE_PROCS_CMD:
                return "123 bash scripts/ingest.sh bpl"
            return "VERDICT: NOT GOOD -- JAR is 3 hours older than the latest commit."

        with mock.patch.object(pf, "ssm_run", side_effect=fake_ssm), \
                mock.patch.object(pf, "_run_sbt_assembly", side_effect=AssertionError("built")), quiet():
            self.assertFalse(pf.check_jar_freshness(auto_rebuild=True))


class S3DeliveryCheckTest(unittest.TestCase):
    """_check_s3_endpoint reports what the harvest's own resolver decides."""

    def run_check(self, stdout, rc=0, stderr="", hub="florida"):
        seen = {}

        def fake_main(argv):
            seen["argv"] = argv
            print(stdout)
            print(stderr, file=sys.stderr)
            return rc

        fake = types.SimpleNamespace(main=fake_main, fd=types.SimpleNamespace(AWS_PROFILE=None))
        out = io.StringIO()
        with mock.patch.object(pf, "_resolver", return_value=fake), contextlib.redirect_stdout(out):
            result = pf._check_s3_endpoint("s3://dpla-hub-fl/old/2026-05-24/", hub)
        return result, out.getvalue(), seen.get("argv", [])

    def test_current_month_delivery_passes(self):
        ok, text, _ = self.run_check("RESULT=ok\nDELIVERY=s3://dpla-hub-fl/x.jsonl\n"
                                     "DELIVERY_DATE=20261201\nCURRENT_MONTH=yes")
        self.assertTrue(ok)
        self.assertIn("will read s3://dpla-hub-fl/x.jsonl", text)

    def test_earlier_unpublished_delivery_passes_with_a_warning(self):
        ok, text, _ = self.run_check("RESULT=ok\nDELIVERY=s3://dpla-hub-fl/2026-10-01/\n"
                                     "DELIVERY_DATE=20261001\nCURRENT_MONTH=no")
        self.assertTrue(ok)
        self.assertIn("earlier month", text)

    def test_published_delivery_fails(self):
        ok, text, _ = self.run_check("RESULT=published\nDELIVERY=s3://dpla-hub-fl/a/\n"
                                     "LAST_SNAPSHOT=20261001_000000-florida-x", rc=3)
        self.assertFalse(ok)
        self.assertIn("No new delivery", text)

    def test_empty_bucket_fails(self):
        ok, text, _ = self.run_check("RESULT=none\nREASON=no delivery in s3://dpla-hub-fl/", rc=2)
        self.assertFalse(ok)
        self.assertIn("no delivery in s3://dpla-hub-fl/", text)

    def test_unreadable_master_dataset_only_warns(self):
        ok, text, _ = self.run_check("", rc=1, stderr="Can't check whether s3://x was already published: denied")
        self.assertTrue(ok)
        self.assertIn("checks this itself", text)

    def test_other_errors_fail(self):
        ok, _, _ = self.run_check("", rc=1, stderr="something else")
        self.assertFalse(ok)

    def test_uses_bucket_and_master_prefix(self):
        _, _, argv = self.run_check("RESULT=ok\nDELIVERY=s3://b/x\nDELIVERY_DATE=20261201\nCURRENT_MONTH=yes",
                                    hub="tn")
        self.assertEqual(argv[argv.index("--master-prefix") + 1], "tennessee")

    def test_needs_a_hub(self):
        with quiet():
            self.assertFalse(pf._check_s3_endpoint("s3://dpla-hub-fl/", None))


class SmithsonianDeliveryTest(unittest.TestCase):
    """The harvest must read the delivery the launcher prepared, not i3.conf's date."""

    CONF = ('smithsonian.harvest.type = "file"\n'
            'smithsonian.harvest.endpoint = "/old/2026-08-03/"\n'
            'ohio.harvest.endpoint = "s3://dpla-hub-ohio/"\n')
    LOADCOUNT = ("SIL_DPLA total records = 15,860\n\nrecord totals:\n"
                 "edanmdm total records = 7,616,026\nead total records = 420,670\n")

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        (self.root / "scripts").mkdir()
        (self.root / "i3.conf").write_text(self.CONF)
        (self.root / "scripts" / "common.sh").write_text(f'I3_CONF="{self.root}/i3.conf"\n')
        self.folder = self.root / "originalRecords" / "2026-12-03"
        self.folder.mkdir(parents=True)
        self.bg = []

        def run(cmd, **_):
            r = subprocess.run(["bash"], input=cmd, capture_output=True, text=True,
                               env={"PATH": "/usr/bin:/bin", "TMPDIR": str(self.root)})
            if r.returncode:
                raise RuntimeError(r.stderr)
            return r.stdout

        for name, value in (("INGEST_DIR", str(self.root)), ("DATA_ROOT", str(self.root)),
                            ("ssm_run", run), ("ssm_bg", self.bg.append),
                            ("slack_notify", lambda m: None),
                            ("poll_until_done", self.poll)):
            p = mock.patch.object(si, name, value)
            p.start()
            self.addCleanup(p.stop)

    def poll(self, check_fn, log_fn, **_):
        self.first_check = check_fn()
        return "done:/x"

    def harvest(self):
        with quiet(), contextlib.redirect_stderr(io.StringIO()):
            si.run_harvest("2026-12-03")

    def add_harvest(self, endpoint):
        d = self.root / "harvest" / "20261220_000000-smithsonian-OriginalRecord.avro"
        d.mkdir(parents=True)
        (d / "_SUCCESS").touch()
        (d / "_MANIFEST").write_text(f"Provider: smithsonian\nEndpoint: {endpoint}\n")
        os.utime(self.folder, (1, 1))

    def test_harvest_reads_the_prepared_folder(self):
        (self.folder / "SIL_DPLA.xml.gz").touch()
        self.harvest()
        conf = re.match(r"I3_CONF=(\S+/i3\.conf) bash \S+/harvest\.sh smithsonian ", self.bg[0]).group(1)
        self.assertEqual(Path(conf).read_text(),
                         self.CONF.replace("/old/2026-08-03/", f"{self.folder}/"))
        self.assertEqual((self.root / "i3.conf").read_text(), self.CONF)

    def test_stops_when_the_folder_has_no_files(self):
        with self.assertRaises(SystemExit):
            self.harvest()
        self.assertEqual(self.bg, [])

    def test_stops_when_the_conf_has_no_endpoint(self):
        (self.folder / "SIL_DPLA.xml.gz").touch()
        (self.root / "i3.conf").write_text("")
        with self.assertRaises(SystemExit):
            self.harvest()
        self.assertEqual(self.bg, [])

    def test_finished_harvest_of_this_delivery_is_skipped(self):
        (self.folder / "SIL_DPLA.xml.gz").touch()
        self.add_harvest(f"{self.folder}/")
        self.harvest()
        self.assertEqual(self.bg, [])

    def test_newer_harvest_of_another_delivery_is_not_skipped(self):
        (self.folder / "SIL_DPLA.xml.gz").touch()
        self.add_harvest("/old/2026-08-03/")
        self.harvest()
        self.assertEqual(len(self.bg), 1)
        # Nor taken for the new harvest while waiting for it.
        self.assertFalse((self.first_check or "").startswith("done:"))

    def test_count_is_compared_with_the_delivery(self):
        self.assertTrue(si.compare_with_delivery("Record count: 8036696", self.LOADCOUNT).startswith("✓"))
        wrong = si.compare_with_delivery("Record count: 7963577", self.LOADCOUNT)
        self.assertTrue(wrong.startswith("⚠"))
        self.assertIn("-73,119", wrong)
        self.assertIn("Couldn't compare", si.compare_with_delivery("Record count: 1", ""))

    def test_preflight_checks_the_bucket_not_the_conf_folder(self):
        with mock.patch.object(pf, "lookup_hub_in_conf", return_value=("/old/2026-08-03/", "file")), \
             mock.patch.object(pf.os.path, "exists", return_value=True), \
             mock.patch.object(pf, "check_instance_state") as box, \
             mock.patch.object(pf, "_check_s3_endpoint", return_value=True) as s3, \
             mock.patch.object(sys, "argv", ["pf", "--hub", "smithsonian", "--endpoint-only"]), \
             quiet(), self.assertRaises(SystemExit) as e:
            pf.main()
        self.assertEqual(e.exception.code, 0)
        s3.assert_called_once_with("s3://dpla-hub-si/", "smithsonian")
        box.assert_not_called()


class VirginiasDownloadTest(unittest.TestCase):
    """Runs the real download shell with a stub curl."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.dest = self.root / "input"
        self.conf = self.root / "i3.conf"
        self.conf.write_text(f'virginias.harvest.endpoint = "{self.dest}"\n')
        with zipfile.ZipFile(self.root / "good.zip", "w") as z:
            z.writestr("a.xml", "<a/>")
        self.curl(f'cp {self.root}/good.zip "$out"')
        for name, value in (("DEST", str(self.dest)), ("BOX_CONF", str(self.conf)),
                            ("ssm_run", self.run_shell), ("new_repos", lambda: [])):
            p = mock.patch.object(va, name, value)
            p.start()
            self.addCleanup(p.stop)

    def curl(self, body):
        f = self.root / "curl"
        f.write_text('#!/bin/bash\nwhile [ $# -gt 1 ]; do [ "$1" = -o ] && out="$2"; shift; done\n'
                     f'url="$1"\n{body}\n')
        f.chmod(0o755)

    def run_shell(self, cmd, **_):
        r = subprocess.run(["bash"], input=cmd, capture_output=True, text=True,
                           env={"PATH": f"{self.root}:{os.path.dirname(sys.executable)}:/usr/bin:/bin"})
        return ("Failed" if r.returncode else "Success"), r.stdout, r.stderr

    def main(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            va.main()
        return out.getvalue()

    def test_no_conf_edit_when_the_path_is_right(self):
        out = self.main()
        self.assertIn("needs no edit", out)
        self.assertNotIn("commit", out)
        self.assertEqual(len(list(self.dest.glob("*.zip"))), len(va.REPOS))

    def test_says_so_when_the_box_points_elsewhere(self):
        self.conf.write_text('virginias.harvest.endpoint = "/old"\n')
        out = self.main()
        self.assertIn('virginias.harvest.endpoint = "/old"', out)
        self.assertIn("commit and push", out)

    def test_failed_download_stops_and_leaves_nothing_to_harvest(self):
        self.curl(f'case "$url" in */wvu/*) exit 22;; esac; cp {self.root}/good.zip "$out"')
        with self.assertRaises(SystemExit) as e:
            self.main()
        self.assertIn("Don't launch", str(e.exception))
        self.assertFalse(self.dest.exists())

    def test_error_page_saved_as_a_zip_stops(self):
        self.curl('echo "<html>Not Found</html>" > "$out"')
        with self.assertRaises(SystemExit):
            self.main()
        self.assertFalse(self.dest.exists())

    def test_zip_with_a_damaged_file_inside_stops(self):
        # The zip's file list is intact, so only reading the contents finds this.
        with zipfile.ZipFile(self.root / "good.zip", "w") as z:
            z.writestr("a.xml", "<a>original</a>")
        data = (self.root / "good.zip").read_bytes()
        (self.root / "good.zip").write_bytes(data.replace(b"original", b"damaged!"))
        with self.assertRaises(SystemExit):
            self.main()
        self.assertFalse(self.dest.exists())

    def test_endpoint_is_the_one_the_harvest_would_use(self):
        good = f'virginias.harvest.endpoint = "{self.dest}"\n'
        for conf, ok in ((f"  {good}", True), (f'virginias.harvest.endpoint = "/old"\n{good}', True),
                         (f'{good}  virginias.harvest.endpoint = "/old"\n', False),
                         (f'virginias.harvest.endpoint = "{self.dest} "\n', False)):
            with self.subTest(conf=conf):
                self.conf.write_text(conf)
                self.assertEqual("needs no edit" in self.main(), ok)

    def test_new_repo_is_flagged(self):
        with mock.patch.object(va, "new_repos", return_value=["odu"]):
            self.assertIn("doesn't download: odu", self.main())

    def test_failed_repo_check_does_not_block(self):
        for error in (OSError("offline"), http.client.IncompleteRead(b"")):
            with mock.patch.object(va, "new_repos", side_effect=error):
                self.assertIn("needs no edit", self.main())


class PrimoEndpointTest(unittest.TestCase):
    """The Primo check: runs the real probe script against a local server."""

    CONF = """\
mississippi.harvest.type = "api"
mississippi.harvest.apiKey = "SECRETKEY"
mississippi.harvest.discovery.viewParams = "vid=01USM_INST:MDL,tab=MDL,scope=MDL"
mississippi.harvest.discovery.endpoint = "{url}"
getty.harvest.type = "api"
getty.harvest.apiKey = "SECRETKEY"
getty.harvest.discovery.viewParams = "vid=DPLA,tab=dpla,scope=DPLA"
getty.harvest.discovery.endpoint = "{url}"
ia.harvest.type = "api"
# ia.harvest.discovery.viewParams = "vid=NO"
"""

    def check(self, hub, status=200, conf=None, box=True):
        """Run check_primo_endpoint(hub) against a server answering `status`."""
        seen = []

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                seen.append(self.path)
                self.send_response(status)
                self.end_headers()
                self.wfile.write(f"error for {self.path}".encode())

            def log_message(self, *args):
                pass

        server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        out = io.StringIO()
        sent = []

        def fake_ssm(cmd, **kw):
            sent.append(cmd)
            return subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, check=True).stdout

        try:
            with tempfile.TemporaryDirectory() as d:
                url = f"http://127.0.0.1:{server.server_port}/search"
                Path(d, "i3.conf").write_text(self.CONF.format(url=url) if conf is None else conf)
                with mock.patch.dict(pf.CONF_REPO, {"path": d}), \
                        mock.patch.object(pf, "CONF_PATH", str(Path(d, "i3.conf"))), \
                        mock.patch.object(pf, "INSTANCE_ID", "i-0" if box else ""), \
                        mock.patch.object(pf, "ssm_run", side_effect=fake_ssm), \
                        contextlib.redirect_stdout(out):
                    passed = pf.check_primo_endpoint(hub)
        finally:
            server.shutdown()
            server.server_close()
        self.assertNotIn("SECRETKEY", out.getvalue() + "".join(sent))
        self.assertEqual(bool(sent), box)
        return passed, out.getvalue(), seen

    def test_accepted_request_passes(self):
        passed, _, seen = self.check("mississippi")
        self.assertTrue(passed)
        self.assertEqual(len(seen), 1)
        for part in ("vid=01USM_INST%3AMDL", "scope=MDL", "limit=1", "apikey=SECRETKEY"):
            self.assertIn(part, seen[0])

    def test_runs_without_ssm_on_the_box(self):
        self.assertTrue(self.check("mississippi", box=False)[0])
        self.assertFalse(self.check("mississippi", status=403, box=False)[0])

    def test_refusals_fail(self):
        for status in (400, 401, 403):
            passed, text, _ = self.check("mississippi", status=status)
            self.assertFalse(passed)
            self.assertIn(f"HTTP {status}", text)

    def test_refusal_only_warns_for_an_exit_node_hub(self):
        passed, text, _ = self.check("getty", status=403)
        self.assertTrue(passed)
        self.assertIn("exit node", text)

    def test_other_errors_only_warn(self):
        for status in (429, 500, 503):
            self.assertTrue(self.check("mississippi", status=status)[0])

    def test_missing_settings_fail(self):
        self.assertFalse(self.check("mississippi", conf='mississippi.harvest.apiKey = "SECRETKEY"\n')[0])

    def test_exit_node_hubs_match_ingest_sh(self):
        text = (HERE.parent / "ingest.sh").read_text()
        hubs = re.search(r"^\s*([a-z0-9|_-]+)\)\s*TAILSCALE_EXIT_NODE=", text, re.M).group(1)
        self.assertEqual(set(hubs.split("|")), pf.EXIT_NODE_HUBS)

    def test_is_primo_hub(self):
        with tempfile.TemporaryDirectory() as d:
            conf = Path(d, "i3.conf")
            conf.write_text(self.CONF)
            self.assertTrue(pf.is_primo_hub("getty", str(conf)))
            self.assertFalse(pf.is_primo_hub("ia", str(conf)))

    def run_main(self, hub, conf_exists):
        """Run preflight's main() --endpoint-only; return the exit code and the Primo calls."""
        with tempfile.TemporaryDirectory() as d:
            conf = Path(d, "i3.conf")
            if conf_exists:
                conf.write_text(self.CONF)
            text = re.sub(r"(?m)^#.*$", "", self.CONF)
            with mock.patch.object(pf, "CONF_PATH", str(conf)), \
                    mock.patch.object(pf, "INSTANCE_ID", "i-0"), \
                    mock.patch.object(pf, "_hub_conf_text", return_value=text), \
                    mock.patch.object(pf, "ssm_run", return_value=""), \
                    mock.patch.object(pf, "check_instance_state", return_value=True) as started, \
                    mock.patch.object(pf, "check_primo_endpoint", return_value=False) as primo, \
                    mock.patch.object(sys, "argv", ["x", "--hub", hub, "--endpoint-only", "--non-interactive"]), \
                    quiet(), self.assertRaises(SystemExit) as cm:
                pf.main()
        return cm.exception.code, primo.call_count, started.call_count

    def test_main_checks_primo_hubs_only(self):
        for conf_exists in (True, False):  # an operator's machine, GitHub Actions
            self.assertEqual(self.run_main("mississippi", conf_exists), (1, 1, 1))
            self.assertEqual(self.run_main("ia", conf_exists)[:2], (0, 0))


# ---------- 4_launch_indexer.py ----------

PRE = "                           PRE "


class SnapshotAgeTest(unittest.TestCase):
    NOW = datetime(2026, 12, 3, tzinfo=timezone.utc)

    def test_date_comes_from_the_folder_name(self):
        listing = (f"{PRE}20260501_184045-nypl-MAP3_1.IndexRecord.jsonl/\n"
                   f"{PRE}20260819_022439-nypl-MAP3_1.IndexRecord.jsonl/\n")
        self.assertEqual(idx.newest_snapshot_date(listing), "20260819")

    def test_ignores_loose_files_and_odd_folders(self):
        listing = (f"2026-12-01 10:00:00   5 notes.txt\n{PRE}old/\n"
                   f"{PRE}20261101_000000-bpl-MAP3_1.IndexRecord.jsonl/\n")
        self.assertEqual(idx.newest_snapshot_date(listing), "20261101")

    CONF = """
nypl.schedule.months = [2, 5, 8, 11]
nypl.schedule.status = "active"
bhl.schedule.months = [3, 6, 9, 12]
bhl.schedule.status = "active"
ct.schedule.months = [3, 9]
ct.schedule.status = "on-hold" # waiting on the hub
tn.schedule.months = [6, 12]
tn.schedule.status = "active"
lc.schedule.months = []
lc.schedule.status = "active"
gone.included_in_index = false
"""

    def snap(self, date):
        return f"{PRE}{date}_000000-x-MAP3_1.IndexRecord.jsonl/\n"

    def test_schedules_parsed_with_s3_names_and_comments(self):
        sched = idx.hub_schedules(self.CONF)
        self.assertEqual(sched["nypl"], ("active", [2, 5, 8, 11]))
        self.assertEqual(sched["ct"], ("on-hold", [3, 9]))
        self.assertEqual(sched["tennessee"], ("active", [6, 12]))
        self.assertNotIn("tn", sched)
        self.assertEqual(idx.excluded_hubs(self.CONF), {"gone"})

    def test_last_due_month_skips_this_month_and_wraps_the_year(self):
        self.assertEqual(idx.last_due_month([2, 5, 8, 11], self.NOW), datetime(2026, 11, 1, tzinfo=timezone.utc))
        self.assertEqual(idx.last_due_month([3, 6, 9, 12], self.NOW), datetime(2026, 9, 1, tzinfo=timezone.utc))
        jan = datetime(2027, 1, 10, tzinfo=timezone.utc)
        self.assertEqual(idx.last_due_month([6, 12], jan), datetime(2026, 12, 1, tzinfo=timezone.utc))
        self.assertIsNone(idx.last_due_month([], self.NOW))

    def test_hub_that_missed_its_scheduled_month_is_flagged(self):
        sched = idx.hub_schedules(self.CONF)
        listings = {"nypl": self.snap("20260825"), "bhl": self.snap("20260923")}
        problems, _ = idx.stale_snapshots(listings, self.NOW, sched)
        problems = dict(problems)
        self.assertIn("nypl", problems)
        self.assertIn("2026-08-25", problems["nypl"])
        self.assertIn("November 2026", problems["nypl"])
        self.assertNotIn("bhl", problems)  # September run done; December's may still be going

    def test_on_hold_hubs_are_not_checked(self):
        sched = idx.hub_schedules(self.CONF)
        problems, skipped = idx.stale_snapshots({"ct": None}, self.NOW, sched)
        self.assertEqual(problems, [])
        self.assertEqual(skipped, {"on hold": ["ct"]})

    def test_unscheduled_hubs_only_need_a_snapshot(self):
        sched = idx.hub_schedules(self.CONF)
        listings = {"lc": self.snap("20220809"), "esdn": self.snap("20200219"), "new": ""}
        problems, skipped = idx.stale_snapshots(listings, self.NOW, sched)
        self.assertEqual(problems, [("new", "no JSONL snapshot")])
        self.assertEqual(skipped, {"no scheduled months": ["lc"], "not in i3.conf": ["esdn"]})

    def test_unlistable_active_hub_is_flagged(self):
        sched = idx.hub_schedules(self.CONF)
        problems, _ = idx.stale_snapshots({"nypl": None}, self.NOW, sched)
        self.assertIn("couldn't list", dict(problems)["nypl"])

    def test_check_skips_excluded_and_on_hold_hubs(self):
        with mock.patch.object(idx, "conf_from_origin", return_value=(self.CONF, "sha")), \
                mock.patch.object(idx, "get_all_hubs", return_value=["gone", "ct", "bhl"]), \
                mock.patch.object(idx.subprocess, "run",
                                  return_value=completed(out=self.snap("20260923"))) as run, \
                quiet():
            idx.check_hub_snapshot_ages(non_interactive=True)
        listed = [c.args[0][-3] for c in run.call_args_list]
        self.assertEqual(listed, ["s3://dpla-master-dataset/bhl/jsonl/"])


class AliasSwapTest(unittest.TestCase):
    INDICES = ["dpla-all-20261202-191742", "dpla-all-20261109-163841", "dpla-all-20261105-142435"]

    def test_target_must_exist_and_not_be_live(self):
        live = "dpla-all-20261109-163841"
        self.assertEqual(idx.swap_target_problem("dpla-all-20261202-191742", live, self.INDICES), "")
        self.assertIn("isn't in Elasticsearch", idx.swap_target_problem("dpla-all-20261203-000000", live, self.INDICES))
        self.assertIn("already the live", idx.swap_target_problem(live, live, self.INDICES))
        self.assertIn("isn't a dpla-all", idx.swap_target_problem("dpla_alias", live, self.INDICES))

    def test_count_drop(self):
        self.assertAlmostEqual(idx.count_drop(100, 90), 0.10)
        self.assertLess(idx.count_drop(100, 110), 0)
        self.assertIsNone(idx.count_drop(None, 5))
        self.assertIsNone(idx.count_drop(0, 5))

    def test_cleanup_keeps_rollback_when_a_partial_index_is_newer(self):
        # New live index, a partial index from an aborted run, the previous live one.
        all_indices = ["dpla-all-20261210-000000", "dpla-all-20261202-191742",
                       "dpla-all-20261109-163841", "dpla-all-20261105-142435"]
        keep = {"dpla-all-20261210-000000", "dpla-all-20261109-163841"}
        self.assertEqual(idx.indices_to_delete(all_indices, keep),
                         ["dpla-all-20261202-191742", "dpla-all-20261105-142435"])

    def run_swap(self, new_count, old_count=53_138_537, older=0):
        cat = ("index docs.count creation.date.string\n"
               "dpla-all-20261210-000000 0 x\ndpla-all-20261109-163841 0 x\n"
               + "".join(f"dpla-all-2025{i:04d}-000000 0 x\n" for i in range(older)))
        alias = '{"dpla-all-20261109-163841":{"aliases":{"dpla_alias":{}}}}'
        counts = {"dpla-all-20261109-163841": old_count, "dpla-all-20261210-000000": new_count}

        def fake_ssm(instance, cmd, **kw):
            if "_cat/indices" in cmd:
                return cat
            if "_alias/dpla_alias" in cmd:
                return alias
            if "_aliases" in cmd:
                return '{"acknowledged": false}'  # stop before cleanup
            raise AssertionError(f"unexpected: {cmd}")

        with mock.patch.object(idx, "ssm_run", side_effect=fake_ssm), \
                mock.patch.object(idx, "index_count", side_effect=lambda i: counts.get(i)), \
                mock.patch.object(idx, "slack_notify"), quiet():
            try:
                idx.do_alias_swap(non_interactive=True)
            except SystemExit as e:
                return str(e.code)
        return "swapped"

    def test_ci_refuses_a_big_drop(self):
        self.assertIn("fewer docs", self.run_swap(new_count=2_474_837))

    def test_ci_refuses_an_empty_index(self):
        self.assertIn("has documents", self.run_swap(new_count=0))

    def test_ci_refuses_when_the_live_count_is_unknown(self):
        self.assertIn("drop limit can't be checked", self.run_swap(new_count=53_000_000, old_count=None))

    def test_ci_swaps_over_an_empty_live_index(self):
        self.assertEqual(self.run_swap(new_count=53_000_000, old_count=0), "swapped")

    def test_ci_swaps_with_more_than_ten_indices(self):
        self.assertEqual(self.run_swap(new_count=53_200_000, older=12), "swapped")


# ---------- 5_post_indexer.py ----------

class PostIndexerDatesTest(unittest.TestCase):
    def test_files_from_before_midnight_still_count(self):
        rows = [["2026-12-03", "23:50:00", "1", "2026/12/all.parquet/part-0"],
                ["2026-12-04", "00:10:00", "1", "2026/12/bpl.jsonl/part-0"],
                ["2026-11-02", "10:00:00", "1", "2026/12/old.jsonl/part-0"]]
        self.assertEqual(post.stale_export_dirs(rows, "2026-12-03"), ["old.jsonl"])

    def test_file_since_start_day(self):
        with mock.patch.object(post, "aws", return_value="2026-12-03 23:59:00  10 _MANIFEST"), quiet():
            self.assertTrue(post.check_s3_file_since("s3://x/_MANIFEST", "m", "2026-12-03"))
            self.assertFalse(post.check_s3_file_since("s3://x/_MANIFEST", "m", "2026-12-04"))

    def test_batch_jar_only_built_from_a_git_checkout(self):
        with mock.patch.object(post, "BATCH_REPO_DIR", "/nonexistent/batch"):
            self.assertIn("isn't a git checkout", post.batch_repo_problem())


# ---------- helper_scripts/run_monthly_batch.py ----------

class PostIndexerSummaryTest(unittest.TestCase):
    def test_problems_are_listed_in_the_terminal(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            post.print_problems(["not updated since 2026-12-03: hub_stats.json"])
        self.assertIn("finished with problems", out.getvalue())
        self.assertIn("hub_stats.json", out.getvalue())

    def test_problems_are_not_posted_to_slack(self):
        src = (PKG / "5_post_indexer.py").read_text()
        self.assertNotIn("post-indexer done, with problems", src)


class MonthlyBatchTest(unittest.TestCase):
    def test_uses_the_hubs_s3_folder(self):
        with mock.patch.object(batch.subprocess, "run",
                               return_value=completed(out=f"{PRE}20261201_000000-hathi-x.jsonl/\n")) as run:
            self.assertTrue(batch.already_ran_this_month("hathi", 12, 2026))
        self.assertIn("s3://dpla-master-dataset/hathitrust/jsonl/", run.call_args.args[0])

    def test_empty_folder_means_not_run(self):
        with mock.patch.object(batch.subprocess, "run", return_value=completed(rc=1)):
            self.assertFalse(batch.already_ran_this_month("tn", 12, 2026))

    def test_killed_listing_raises(self):
        with mock.patch.object(batch.subprocess, "run", return_value=completed(rc=-15)):
            with self.assertRaises(RuntimeError):
                batch.already_ran_this_month("bpl", 12, 2026)

    def test_failed_busy_check_raises(self):
        failed = completed(out=json.dumps({"Status": "Failed", "StandardOutputContent": "",
                                           "StandardErrorContent": "pgrep failed (exit 2)"}))
        with mock.patch.object(batch, "_ssm_send", return_value="cmd-1"), \
                mock.patch.object(batch.subprocess, "run", return_value=failed), \
                mock.patch.object(batch.time, "sleep"):
            with self.assertRaises(RuntimeError) as cm:
                batch.running_on_box()
        self.assertIn("pgrep failed", str(cm.exception))

    def test_failed_busy_check_blocks_launch(self):
        with mock.patch.object(sys, "argv", ["run_monthly_batch.py", "--month", "12"]), \
                mock.patch.object(batch, "INSTANCE_ID", "i-test"), \
                mock.patch.object(batch, "get_monthly_hubs", return_value=(["bpl"], [])), \
                mock.patch.object(batch, "running_on_box", side_effect=RuntimeError("Failed")), \
                mock.patch.object(batch, "fire_batch") as fire, quiet(), \
                self.assertRaises(SystemExit) as cm:
            batch.main()
        self.assertIn("Couldn't check", str(cm.exception.code))
        fire.assert_not_called()

    def test_real_s3_error_raises(self):
        with mock.patch.object(batch.subprocess, "run",
                               return_value=completed(rc=255, err="AccessDenied")):
            with self.assertRaises(RuntimeError):
                batch.already_ran_this_month("bpl", 12, 2026)

    def run_main(self, *argv, busy=""):
        with mock.patch.object(sys, "argv", ["run_monthly_batch.py", *argv]), \
                mock.patch.object(batch, "INSTANCE_ID", "i-test"), \
                mock.patch.object(batch, "get_monthly_hubs", return_value=(["bpl", "tn"], [])), \
                mock.patch.object(batch, "running_on_box", return_value=busy), \
                mock.patch.object(batch, "fire_batch") as fire, quiet():
            try:
                batch.main()
                code = None
            except SystemExit as e:
                code = e.code
        return code, fire

    def test_busy_box_blocks_launch(self):
        code, fire = self.run_main("--month", "12", busy="1 bash scripts/ingest.sh florida")
        self.assertIn("Not launching", str(code))
        fire.assert_not_called()

    def test_busy_box_dry_run_still_lists(self):
        code, fire = self.run_main("--month", "12", "--dry-run", busy="1 bash scripts/ingest.sh florida")
        self.assertEqual(code, 0)
        fire.assert_not_called()

    def test_idle_box_launches(self):
        code, fire = self.run_main("--month", "12")
        self.assertIsNone(code)
        fire.assert_called_once()


if __name__ == "__main__":
    unittest.main()
