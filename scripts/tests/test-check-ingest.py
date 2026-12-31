#!/usr/bin/env python3
"""Tests for ingest_pipeline_python/helper_scripts/check_ingest.py.

Runs the real probe against a made-up data folder with stub `ps` and `aws`
commands, so it needs no access to AWS or the ingest EC2.
Run: python3 scripts/tests/test-check-ingest.py
"""

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT / "ingest_pipeline_python" / "helper_scripts"))
import check_ingest as ci  # noqa: E402

STUB_AWS = """#!/usr/bin/env python3
import os, sys, time
root = os.environ["FAKE_S3"]
if os.path.exists(root + ".down"):
    sys.exit("An error occurred (AccessDenied)")
path = sys.argv[3].replace("s3://dpla-master-dataset", root)
if sys.argv[2] == "cp":
    print(open(path).read())
elif not os.path.isdir(path):
    sys.exit(1)
else:
    for n in sorted(os.listdir(path)):
        f = os.path.join(path, n)
        if os.path.isdir(f):
            print("                           PRE %s/" % n)
        else:
            t = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(os.path.getmtime(f)))
            print("%s %10d %s" % (t, os.path.getsize(f), n))
"""
SCHEMA = {"harvest": "OriginalRecord.avro", "mapping": "MAP4_0.MAPRecord.avro",
          "enrichment": "MAP4_0.EnrichRecord.avro", "jsonl": "MAP3_1.IndexRecord.jsonl"}
SCRIPTS = "/home/ec2-user/ingestion3/scripts"
MIN, HOUR, DAY = 60, 3600, 86400


class CheckIngestTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.data, self.i3, self.s3 = self.home / "data", self.home / "ingestion3", self.home / "s3"
        for d in (self.data, self.i3 / "logs" / "status", self.s3, self.home / "bin"):
            d.mkdir(parents=True)
        self.stub("aws", STUB_AWS)
        self.now = time.time()
        self.ps()

    def stub(self, name, text):
        path = self.home / "bin" / name
        path.write_text(text)
        path.chmod(0o755)

    def ps(self, *procs):
        """Processes on the box, each (age in seconds, command)."""
        rows = "\n".join(f"  {100 + i} {int(age)} {args}" for i, (age, args) in enumerate(procs))
        self.stub("ps", f"#!/bin/sh\ncat <<'EOF_PS'\n{rows}\nEOF_PS\n")

    def write(self, path, text, ago):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        os.utime(path, (self.now - ago, self.now - ago))

    def stamp(self, ago):
        return time.strftime("%Y%m%d_%H%M%S", time.localtime(self.now - ago))

    def run_dir(self, stage, start, end=None, count=1000, source=None, hub="nypl"):
        """A run folder started `start` seconds ago; end=None: not finished."""
        d = self.data / hub / stage / f"{self.stamp(start)}-{hub}-{SCHEMA[stage]}"
        d.mkdir(parents=True)
        if end is not None:
            origin = f"Input: {source}" if source else "Endpoint: s3://bucket/x.zip"
            self.write(d / "_MANIFEST", f"Activity: {stage}\nRecord count: {count:,}\n{origin}\n", end)
            self.write(d / "part-0.gz", "x", end)
            self.write(d / "_SUCCESS", "", end)
        return d

    def full_run(self, ago, count=1000):
        """All four steps, 10 minutes each, the last ending `ago` seconds ago."""
        dirs = []
        for i, stage in enumerate(ci.STAGES):
            end = ago + (3 - i) * 10 * MIN
            dirs.append(self.run_dir(stage, end + 10 * MIN, end, count, dirs[-1] if dirs else None))
        return dirs[-1]

    def publish(self, jsonl, ago, only=None):
        for f in jsonl.iterdir():
            if only is None or f.name in only:
                self.write(self.s3 / "nypl" / "jsonl" / jsonl.name / f.name, f.read_text(), ago)

    def status(self, status, ago, error=None):
        self.write(self.i3 / "logs" / "status" / "nypl.status",
                   json.dumps({"hub": "nypl", "status": status, "error": error}), ago)

    def probe(self, hub="nypl"):
        env = {**os.environ, "PATH": f"{self.home / 'bin'}:{os.environ['PATH']}", "FAKE_S3": str(self.s3)}
        r = subprocess.run([sys.executable, "-", hub, str(self.data), str(self.i3),
                            f"s3://dpla-master-dataset/{hub}"],
                           input=ci.PROBE, capture_output=True, text=True, env=env)
        self.assertEqual(r.returncode, 0, r.stderr)
        return json.loads(r.stdout.split("CHECK_INGEST=", 1)[1])

    def report(self, hub="nypl"):
        return ci.report(self.probe(hub))

    def line(self, text, start):
        return next(l for l in text.splitlines() if l.strip().startswith(start))

    def java(self, entry, hub="nypl"):
        return (f"java -Xmx15g -Dspark.sql.parquet.enableVectorizedReader=false -cp /x/ingestion3.jar "
                f"dpla.ingestion3.entries.ingest.{entry} --output=/home/ec2-user/data --name={hub}")

    # ---------- running ----------
    def test_running_step_comes_from_the_java_process(self):
        old = self.full_run(30 * DAY, 900)
        self.publish(old, 30 * DAY)
        h = self.run_dir("harvest", 30 * MIN, 20 * MIN, 1019469)
        self.run_dir("mapping", 20 * MIN, 10 * MIN, 1019467, h)
        self.ps((31 * MIN, f"bash {SCRIPTS}/ingest.sh nypl"), (9 * MIN, f"bash {SCRIPTS}/ingest.sh nypl"),
                (9 * MIN, self.java("EnrichEntry")))
        out = self.report()
        self.assertIn("RUNNING: enrichment (step 3 of 5), 9m so far", out)
        self.assertIn("31m ago", out)
        self.assertRegex(self.line(out, "harvest"), r"done +1,019,469 .*took 10m")
        self.assertRegex(self.line(out, "enrichment"), r"running .*last time took 10m")
        self.assertIn("waiting", self.line(out, "jsonl"))
        self.assertIn("Last published: 900", out)

    def test_a_run_longer_than_a_day_isnt_wrapped(self):
        self.ps((30 * HOUR, f"bash {SCRIPTS}/ingest.sh nypl"), (30 * HOUR, self.java("HarvestEntry")))
        self.assertIn("RUNNING: harvest (step 1 of 5), 1d 6h so far", self.report())

    def test_other_hubs_with_similar_names_dont_match(self):
        self.ps((MIN, f"bash {SCRIPTS}/ingest.sh minnesota"), (MIN, self.java("MappingEntry", "minnesota")))
        for hub in ("mi", "pa"):
            out = self.report(hub)
            self.assertIn("NO RUN FOUND", out)
            self.assertIn("Also running on the box: minnesota", out)

    def test_resumed_run_marks_the_steps_it_reuses(self):
        h = self.run_dir("harvest", 5 * DAY, 4 * DAY)
        self.run_dir("mapping", 4 * DAY, 3 * DAY, source=h)
        self.ps((5 * MIN, f"bash {SCRIPTS}/ingest.sh nypl --resume-from enrichment"),
                (4 * MIN, self.java("EnrichEntry")))
        out = self.report()
        self.assertIn("earlier run", self.line(out, "harvest"))
        self.assertIn("earlier run", self.line(out, "mapping"))
        self.assertIn("running", self.line(out, "enrichment"))

    def test_harvest_only_and_held_back_runs_say_what_wont_run(self):
        self.ps((MIN, f"bash {SCRIPTS}/ingest.sh nypl --harvest-only"), (MIN, self.java("HarvestEntry")))
        self.assertIn("not in this run", self.line(self.report(), "mapping"))
        self.ps((MIN, f"bash {SCRIPTS}/ingest.sh nypl --skip-s3-sync"), (MIN, self.java("HarvestEntry")))
        out = self.report()
        self.assertIn("waiting", self.line(out, "jsonl"))
        self.assertIn("not in this run", self.line(out, "S3 publish"))

    def test_uploading_between_steps(self):
        h = self.run_dir("harvest", 20 * MIN, 5 * MIN)
        self.ps((21 * MIN, f"bash {SCRIPTS}/ingest.sh nypl"),
                (MIN, f"/usr/bin/python3 -s /usr/bin/aws s3 sync /home/ec2-user/data/nypl/harvest/{h.name} s3://x/"))
        self.assertIn("RUNNING: uploading the harvest to S3", self.report())

    def test_publishing(self):
        self.full_run(MIN)
        self.ps((HOUR, f"bash {SCRIPTS}/ingest.sh nypl"), (30, f"bash {SCRIPTS}/s3-sync.sh nypl jsonl"))
        out = self.report()
        self.assertIn("RUNNING: publishing to S3 (step 5 of 5)", out)
        self.assertIn("done", self.line(out, "jsonl"))

    def test_waiting_in_a_batch(self):
        script = self.home / "monthly-batch-Ab12Cd.sh"
        script.write_text("#!/bin/bash\nHUBS=(minnesota nypl)\n")
        self.publish(self.full_run(30 * DAY), 30 * DAY)
        self.ps((HOUR, f"bash {script}"), (HOUR, f"bash {SCRIPTS}/ingest.sh minnesota"))
        self.assertIn("Waiting its turn in the monthly batch, now on minnesota", self.report())

    # ---------- harvest progress ----------
    def harvesting(self, name, lines):
        self.ps((HOUR, f"bash {SCRIPTS}/ingest.sh nypl"), (HOUR, self.java("HarvestEntry")))
        self.write(self.i3 / "logs" / f"{name}-nypl-{self.stamp(HOUR)}.log", "cut line\n" + "\n".join(lines), 0)
        return self.report()

    def test_oai_progress_is_for_the_set_it_is_on(self):
        out = self.harvesting("oai-harvest", [
            "2026-12-17T23:50:00 | set=a | token=t | cursor=9000 | total=9000 | url=u | status=ok",
            "2026-12-17T23:55:00 | set=b | token=t | cursor=0 | total=4000 | url=u | status=ok",
            "2026-12-18T00:05:00 | set=b | token=t | cursor=1000 | total=4000 | url=u | status=ok"])
        self.assertIn("1,000 of 4,000 (25%) of set b", out)
        self.assertIn("About 30m left for this set", out)

    def test_hathi_cursor_is_read_from_its_token(self):
        out = self.harvesting("oai-harvest", [
            "2026-06-11T16:48:03 | set=- | token=marc21.s(x).u(2026-06-11T20:47:59Z):500-1000-AoE | "
            "cursor=- | total=1000 | url=u | status=ok"])
        self.assertIn("500 of 1,000 (50%)", out)

    def test_a_feed_with_no_total_is_measured_against_the_last_harvest(self):
        def bhl(pages):  # BHL's real token: no cursor, no total
            return "\n".join(f"2026-12-17T10:00:00 | set=item | token=||item|mods|item:{i}|2026-12-31T16:00:22Z | "
                             f"cursor=- | total=- | url=u | status={s}" for i in range(pages) for s in ("pending", "ok"))
        self.run_dir("harvest", 30 * DAY, 29 * DAY)
        self.write(self.i3 / "logs" / f"oai-harvest-nypl-{self.stamp(30 * DAY - 5)}.log", bhl(400), 29 * DAY)
        # A later attempt that never finished isn't the one to measure against.
        self.run_dir("harvest", 9 * DAY)
        self.write(self.i3 / "logs" / f"oai-harvest-nypl-{self.stamp(9 * DAY - 5)}.log", bhl(7), 9 * DAY)
        for days in range(2, 9):  # more unfinished attempts than the report keeps
            self.run_dir("harvest", days * DAY)
        self.run_dir("harvest", HOUR)
        out = self.harvesting("oai-harvest", [bhl(100)])
        self.assertIn("100 pages fetched", out)
        self.assertIn("took 400 pages. If this one is the same size: 25%, about 3h 0m left", out)
        out = self.harvesting("oai-harvest", [bhl(401)])
        self.assertIn("should be nearly done", out)

    def test_a_feed_with_no_total_and_no_earlier_harvest(self):
        out = self.harvesting("oai-harvest", ["2026-12-17T10:00:00 | set=a | token=x | cursor=- | total=- | url=u | status=ok"])
        self.assertIn("1 page fetched", out)
        self.assertNotIn("The last finished harvest", out)

    def test_a_stuck_feed_shows_when_the_last_page_really_came(self):
        def at(ago):
            return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(self.now - ago))
        rest = "set=a | token=x | cursor=- | total=- | url=u | status="
        # The log itself was written just now, by the page being waited for.
        out = self.harvesting("oai-harvest", [f"{at(40 * MIN)} | {rest}ok", f"{at(20 * MIN)} | {rest}FAILED",
                                              f"{at(0)} | {rest}pending"])
        self.assertIn("1 page fetched, the last one 40m ago", out)

    # ---------- no hub given ----------
    def current(self):
        """report_current() with the probes run here, against the stand-in box."""
        def on_box(probe, *args):
            if probe is ci.PROBE:
                return self.probe(args[0])
            env = {**os.environ, "PATH": f"{self.home / 'bin'}:{os.environ['PATH']}"}
            r = subprocess.run([sys.executable, "-", str(self.data), str(self.i3)], input=probe,
                               capture_output=True, text=True, env=env)
            self.assertEqual(r.returncode, 0, r.stderr)
            return json.loads(r.stdout.split("CHECK_INGEST=", 1)[1])
        original, ci.run_on_box = ci.run_on_box, on_box
        try:
            return ci.report_current()
        finally:
            ci.run_on_box = original

    def test_no_hub_reports_everything_running(self):
        self.ps((HOUR, f"bash {SCRIPTS}/ingest.sh nypl"), (HOUR, self.java("HarvestEntry")),
                (MIN, self.java("MappingEntry", "ohio")), (MIN, f"bash {SCRIPTS}/harvest/nara-ingest.sh --month=202612"),
                (MIN, f"bash {SCRIPTS}/discover.sh getty"))
        out = self.current()
        self.assertIn("nypl  RUNNING: harvest", out)
        self.assertIn("ohio  RUNNING: mapping", out)
        self.assertIn("nara  RUNNING: for its progress, python3 special_cases/nara/check_nara.py", out)
        self.assertNotIn("getty", out)

    def test_tennessee_delta_script_on_its_own_is_running(self):
        self.ps((MIN, f"bash {SCRIPTS}/harvest/tn-delta-ingest.sh"))
        out = self.current()
        self.assertIn("tn  RUNNING: between steps", out)
        self.assertIn("(tn-delta-ingest.sh)", out)

    def test_emailing_on_its_own_is_running(self):
        self.ps((MIN, "java -cp x dpla.ingestion3.utils.Emailer /home/ec2-user/data/ohio/mapping/m ohio"))
        self.assertIn("ohio  RUNNING: emailing the hub", self.current())

    def test_nara_named_during_its_own_steps_isnt_reported_idle(self):
        self.ps((MIN, f"bash {SCRIPTS}/harvest/nara-ingest.sh --month=202612"))
        self.assertIn("nara  RUNNING: for its progress", self.report("nara"))

    def test_no_hub_and_nothing_running_reports_the_last_attempt(self):
        self.run_dir("harvest", 2 * DAY, 2 * DAY - HOUR, hub="ohio")
        self.publish(self.full_run(3 * DAY), 3 * DAY)
        self.assertIn("No ingest is running. The last one attempted was ohio:\n\nohio  FINISHED", self.current())
        # A harvest that failed at once leaves a status and no folder.
        self.status("failed", HOUR, "Harvest failed")
        self.assertIn("The last one attempted was nypl:\n\nnypl  FAILED", self.current())

    def test_the_last_attempt_is_the_last_to_start_not_the_last_to_finish(self):
        def status(hub, state, started, ago):
            at = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(self.now - started))
            self.write(self.i3 / "logs" / "status" / f"{hub}.status",
                       json.dumps({"hub": hub, "status": state, "started_at": at}), ago)
        # nypl ran for 9 hours; ohio started and failed during it.
        self.run_dir("harvest", 10 * HOUR, 3 * HOUR)
        self.run_dir("mapping", 3 * HOUR, 2 * HOUR)
        status("nypl", "complete", 10 * HOUR, HOUR)
        status("ohio", "failed", 5 * HOUR, 5 * HOUR - MIN)
        self.assertIn("The last one attempted was ohio:", self.current())
        # Run since, by something that writes no status.
        self.run_dir("mapping", 30 * MIN, 20 * MIN)
        self.assertIn("The last one attempted was nypl:", self.current())

    def test_scripts_keep_the_start_time_across_statuses(self):
        out = self.i3 / "logs" / "status"
        script = (f'source "{ROOT}/scripts/common.sh" >/dev/null\n'
                  f'write_hub_status nypl harvesting --status-dir="{out}"; cp "{out}/nypl.status" "{out}/first"\n'
                  f'sleep 2; write_hub_status nypl complete --status-dir="{out}"')
        env = {k: v for k, v in os.environ.items() if k != "RUN_STARTED_AT"}
        subprocess.run(["bash", "-c", script], check=True, env=env, stdout=subprocess.DEVNULL)
        first, last = (json.loads((out / n).read_text()) for n in ("first", "nypl.status"))
        self.assertEqual([first["status"], last["status"]], ["harvesting", "complete"])
        self.assertEqual(first["started_at"], last["started_at"])
        self.assertLess(first["updated_at"], last["updated_at"])

    def test_no_hub_and_nothing_ever_run(self):
        self.assertIn("No ingest is running, and there's no record", self.current())

    def test_primo_lookups(self):
        out = self.harvesting("harvest", [
            "10:00:00 INFO  [w] P$ - Looked up 5,000 of 20,000 (4,990 retrieved, 10 gone, 0 failed)",
            "10:10:00 INFO  [w] P$ - Looked up 10,000 of 20,000 (9,980 retrieved, 20 gone, 0 failed)"])
        self.assertIn("10,000 of 20,000 (50%) records looked up", out)
        self.assertIn("About 20m left for the lookups", out)

    def test_an_earlier_harvests_log_is_ignored(self):
        self.write(self.i3 / "logs" / f"oai-harvest-nypl-{self.stamp(DAY)}.log",
                   "x\n2026-12-17T10:00:00 | set=- | token=t | cursor=5 | total=10 | url=u", DAY)
        self.ps((HOUR, f"bash {SCRIPTS}/ingest.sh nypl"), (HOUR, self.java("HarvestEntry")))
        self.assertIn("No progress count", self.report())

    # ---------- not running ----------
    def test_published(self):
        self.publish(self.full_run(40 * DAY, 900), 40 * DAY)
        self.publish(self.full_run(HOUR, 1019467), HOUR)
        self.status("complete", HOUR)
        out = self.report()
        self.assertIn("PUBLISHED: 1,019,467 records", out)
        self.assertIn("Published before this: 900", out)

    def test_safety_check_block_is_not_complete(self):
        self.publish(self.full_run(40 * DAY, 900), 40 * DAY)
        self.full_run(HOUR, 500)
        self.status("failed", HOUR)
        out = self.report()
        self.assertIn("BLOCKED: not published", out)
        self.assertIn("skip_safety_check.py nypl", out)
        self.assertIn("Last published: 900", out)
        self.assertNotIn("PUBLISHED:", out)

    def test_blocked_run_published_later(self):
        jsonl = self.full_run(2 * HOUR)
        self.status("failed", 2 * HOUR)
        self.publish(jsonl, HOUR)
        self.assertIn("PUBLISHED: 1,000 records", self.report())

    def test_duplicate_records_block(self):
        self.full_run(HOUR)
        self.status("failed", HOUR, "Uniqueness check: 10 of 1000 unique")
        out = self.report()
        self.assertIn("BLOCKED", out)
        self.assertIn("10 of 1000 unique", out)
        self.assertNotIn("skip_safety_check", out)

    def test_failed_step_shows_the_log(self):
        self.run_dir("harvest", 2 * HOUR, HOUR)
        self.status("failed", 30 * MIN, "Exit 1")
        self.write(self.data / "nypl-ingest.log",
                   "\x1b[0;34m==>\x1b[0m \x1b[0;32mStep 2/5: Mapping nypl...\x1b[0m\n"
                   "GET http://h/?apikey=s3cret&x=1\njava.lang.OutOfMemoryError\n", 30 * MIN)
        out = self.report()
        self.assertIn("FAILED: at mapping", out)
        self.assertIn("java.lang.OutOfMemoryError", out)
        self.assertNotIn("s3cret", out)
        self.assertIn("done", self.line(out, "harvest"))

    def test_failed_harvest_isnt_mixed_with_the_run_before(self):
        self.publish(self.full_run(30 * DAY), 30 * DAY)
        self.write(self.i3 / "logs" / f"harvest-nypl-{self.stamp(2 * HOUR)}.log", "x\nConnection refused\n", HOUR)
        self.status("failed", HOUR, "Exit 1")
        out = self.report()
        self.assertIn("FAILED: at harvest", out)
        self.assertIn("The run before it:", out)
        self.assertIn("Connection refused", out)

    def test_nothing_new_to_harvest(self):
        self.publish(self.full_run(30 * DAY), 30 * DAY)
        self.status("failed", HOUR, "No new delivery (newest already published)")
        out = self.report()
        self.assertIn("No new delivery", out)
        self.assertIn("The run before it:", out)

    def test_killed_run(self):
        self.publish(self.full_run(30 * DAY), 30 * DAY)
        self.status("harvesting", HOUR)
        out = self.report()
        self.assertIn("STOPPED: ended during harvest", out)
        self.assertIn("The run before it:", out)

    def test_killed_during_enrichment(self):
        h = self.run_dir("harvest", 3 * HOUR, 2 * HOUR + 1)
        self.run_dir("mapping", 2 * HOUR, HOUR, source=h)
        self.status("remapping", 2 * HOUR)
        out = self.report()
        self.assertIn("STOPPED", out)
        self.assertNotIn("The run before it:", out)

    def test_finished_harvest_only_run_isnt_a_failure(self):
        self.publish(self.full_run(30 * DAY), 30 * DAY)
        self.run_dir("harvest", 2 * HOUR, HOUR)
        self.status("complete", HOUR)
        out = self.report()
        self.assertIn("FINISHED: stopped after harvest, as asked", out)
        self.assertIn("no output", self.line(out, "mapping"))

    def test_held_back_run(self):
        self.full_run(HOUR)
        self.status("complete", HOUR)
        self.assertIn("FINISHED, NOT PUBLISHED", self.report())

    def test_partial_upload_isnt_published(self):
        self.publish(self.full_run(HOUR), HOUR, only=("_MANIFEST", "_SUCCESS"))
        self.status("failed", HOUR, "Exit 1")
        out = self.report()
        self.assertIn("FAILED: at publishing to S3", out)
        self.assertIn("incomplete", self.line(out, "S3 publish"))

    def test_takedown_edit_in_s3_is_still_published(self):
        jsonl = self.full_run(DAY)
        self.publish(jsonl, DAY)
        self.write(self.s3 / "nypl" / "jsonl" / jsonl.name / "part-0.gz", "shorter now", HOUR)
        self.status("complete", DAY)
        self.assertIn("PUBLISHED", self.report())

    def test_failure_after_publishing_isnt_hidden_by_a_takedown(self):
        jsonl = self.full_run(DAY)
        self.publish(jsonl, DAY)
        self.status("failed", 2 * HOUR, "Exit 1")
        self.write(self.s3 / "nypl" / "jsonl" / jsonl.name / "part-0.gz", "shorter now", HOUR)
        out = self.report()
        self.assertIn("FAILED", out)
        self.assertIn("The run before it:", out)

    def test_failure_just_after_publishing_is_mentioned(self):
        self.publish(self.full_run(HOUR), HOUR)
        self.status("failed", HOUR - 5 * MIN, "Exit 1")
        out = self.report()
        self.assertIn("PUBLISHED", out)
        self.assertIn("A failure was reported after the upload", out)

    def test_last_published_skips_incomplete_uploads(self):
        self.publish(self.full_run(40 * DAY, 900), 40 * DAY)
        for days in (4, 3, 2, 1):
            self.publish(self.full_run(days * DAY), days * DAY, only=("_MANIFEST", "_SUCCESS"))
        self.status("failed", DAY, "Exit 1")
        out = self.report()
        self.assertIn("Last published: 900", out)
        self.assertIn("incomplete", self.line(out, "S3 publish"))

    def test_s3_unreadable_is_unknown_not_unpublished(self):
        self.full_run(HOUR)
        self.status("complete", HOUR)
        Path(f"{self.s3}.down").touch()
        out = self.report()
        self.assertIn("couldn't check whether it was published", out)
        self.assertIn("AccessDenied", out)
        self.assertNotIn("NOT PUBLISHED", out)

    def test_steps_are_matched_by_what_they_were_built_from(self):
        first = self.run_dir("harvest", 5 * HOUR, 5 * HOUR - 60, 111)
        self.run_dir("harvest", 4 * HOUR, 4 * HOUR - 60, 222)
        self.run_dir("mapping", 3 * HOUR, 2 * HOUR, 111, first)
        self.assertIn("111", self.line(self.report(), "harvest"))


if __name__ == "__main__":
    unittest.main()
