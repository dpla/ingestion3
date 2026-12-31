#!/usr/bin/env python3
"""
Check on an ingest: is it running, which step is it on, did it publish.

With no hub, it reports on whatever is running, or on the last ingest attempted
if nothing is.

Sends read-only commands to the ingest EC2 through SSM. What it reports comes
from:
  - the running processes: which step is running, and since when. The Java
    process names the step and the hub, so this works during a monthly batch
    too, when ingest.sh's output isn't kept in <hub>-ingest.log
  - the run folders in /home/ec2-user/data/<hub>/: what finished, and the
    record counts. Each _MANIFEST names the folder it was built from, which is
    how the steps of one run are matched up
  - logs/status/<hub>.status: how ingest.sh ended, and why if it failed
  - s3://dpla-master-dataset/<hub>/jsonl/: whether the result was published

Anything it can't read is reported as unknown.

Usage:
    python3 helper_scripts/check_ingest.py                  # what's running now
    python3 helper_scripts/check_ingest.py p2p              # one hub
"""

import argparse
import json
import os
import re
import shlex
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from hub_conf import INSTANCE_ID, s3_prefix, ssm_run  # noqa: E402

DATA_ROOT = "/home/ec2-user/data"
I3_HOME = "/home/ec2-user/ingestion3"
MASTER = "s3://dpla-master-dataset"
STAGES = ("harvest", "mapping", "enrichment", "jsonl")
HUB_RE = re.compile(r"^[a-z0-9_-]+$")

# Hubs with their own pipeline and monitor.
OWN_MONITOR = {
    "nara": "special_cases/nara/check_nara.py",
    "smithsonian": "special_cases/smithsonian/check_status_smithsonian.py",
    "si": "special_cases/smithsonian/check_status_smithsonian.py",
    "community-webs": "special_cases/community-webs/check_cw.py",
}

# These run on the box and print one JSON object each. They only collect: every
# decision is made here, where it can be tested. Times are epoch seconds, because
# the box's clock and the reader's are in different timezones.
COMMON = r'''
import glob, json, os, re, subprocess, sys, time
STAGES = ("harvest", "mapping", "enrichment", "jsonl")
ANSI = re.compile(r"\x1b\[[0-9;]*m")
SECRET = re.compile(r"(?i)(api_?key=)[^&\s]+")
out = {"now": time.time()}

def read(path, limit=300000):
    """The last `limit` bytes of a file, or '' if it can't be read."""
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            f.seek(max(0, f.tell() - limit))
            return f.read().decode("utf-8", "replace")
    except OSError:
        return ""

def epoch(stamp, fmt):
    try:
        return time.mktime(time.strptime(stamp, fmt))
    except ValueError:
        return None

def clean(line, limit=400):
    return SECRET.sub(r"\1REDACTED", ANSI.sub("", line)).strip()[:limit]

ps = subprocess.run(["ps", "-ww", "-eo", "pid=,etimes=,args="],
                    stdout=subprocess.PIPE, universal_newlines=True, check=True).stdout
out["procs"] = []
for line in ps.splitlines():
    m = re.match(r"\s*(\d+)\s+(\d+)\s+(.*)", line)
    if not m:
        continue
    age, args = int(m.group(2)), m.group(3)
    if re.search(r"^(\S*/)?(bash|java|python3?) .*(\.sh\b|dpla\.ingestion3\.)|^(\S+ )*\S*aws s3 (sync|cp) ", args):
        # Keep the parts that identify the process: Java's come after its flags.
        j = args.find("dpla.ingestion3.")
        out["procs"].append({"age": age, "args": clean(args if j < 0 else "java " + args[j:])})
'''

# When every hub's last attempt started, from its status file (a failed harvest
# can leave no folder) and from run folders made outside the run that describes.
FIND = COMMON + r'''
data, i3 = sys.argv[1:3]
seen, ended = {}, {}
for path in glob.glob(os.path.join(i3, "logs", "status", "*.status")):
    hub = os.path.basename(path)[:-len(".status")]
    try:
        started = json.loads(read(path)).get("started_at") or ""
    except (ValueError, AttributeError):
        started = ""
    ended[hub] = os.path.getmtime(path)
    seen[hub] = epoch(started[:19], "%Y-%m-%dT%H:%M:%S") or ended[hub]
status_start = dict(seen)
for stage in STAGES:
    for d in glob.glob(os.path.join(data, "*", stage, "*")):
        m = re.match(r"(\d{8}_\d{6})-", os.path.basename(d))
        when = epoch(m.group(1), "%Y%m%d_%H%M%S") if m else None
        if when:
            hub = os.path.basename(os.path.dirname(os.path.dirname(d)))
            # A later step of the run the status describes isn't a new attempt.
            if not (hub in ended and status_start[hub] <= when <= ended[hub]):
                seen[hub] = max(when, seen.get(hub, 0))
out["last"] = sorted(([t, h] for h, t in seen.items()), reverse=True)[:5]
print("CHECK_INGEST=" + json.dumps(out))
'''

PROBE = COMMON + r'''
hub, data, i3, s3 = sys.argv[1:5]
out["hub"] = hub

def manifest(text):
    fields = {}
    for line in text.splitlines():
        key, sep, value = line.partition(":")
        if sep:
            fields[key.strip().lower()] = value.strip()
    count = re.sub(r"\D", "", fields.get("record count", ""))
    return {"count": int(count) if count else None,
            "input": os.path.basename(fields.get("input", "").rstrip("/")),
            "endpoint": SECRET.sub(r"\1REDACTED", fields.get("endpoint", ""))[:200]}

out["runs"] = {}
for stage in STAGES:
    runs = []
    for d in glob.glob(os.path.join(data, hub, stage, "*")):
        name = os.path.basename(d)
        m = re.match(r"(\d{8}_\d{6})-", name)
        if not m or not os.path.isdir(d):
            continue
        success = os.path.join(d, "_SUCCESS")
        run = {"name": name, "start": epoch(m.group(1), "%Y%m%d_%H%M%S"),
               "end": os.path.getmtime(success) if os.path.exists(success) else None}
        run.update(manifest(read(os.path.join(d, "_MANIFEST"))))
        runs.append(run)
    runs.sort(key=lambda r: r["name"])
    if stage == "harvest":
        harvests = runs
    out["runs"][stage] = runs[-6:]

path = os.path.join(i3, "logs", "status", hub + ".status")
try:
    status = json.loads(read(path) or "null")
except ValueError:
    status = None
if status:
    out["status"] = {"status": status.get("status"), "error": clean(status.get("error") or ""),
                     "time": os.path.getmtime(path)}

def tail(path):
    lines = [clean(l, 200) for l in read(path, 20000).splitlines()]
    return [l for l in lines if l][-8:]

path = os.path.join(data, hub + "-ingest.log")
if os.path.exists(path):
    steps = re.findall(r"==> *(.*)", ANSI.sub("", read(path, 50000000)))
    out["log"] = {"path": path, "time": os.path.getmtime(path), "size": os.path.getsize(path),
                  "step": steps[-1].strip()[:200] if steps else "", "tail": tail(path)}

def logs(prefix):
    named = re.compile(re.escape(prefix + hub) + r"-(\d{8}_\d{6})\.log$")
    return [(m.group(1), os.path.join(i3, "logs", n)) for n in os.listdir(os.path.join(i3, "logs"))
             for m in [named.match(n)] if m] if os.path.isdir(os.path.join(i3, "logs")) else []

def newest(prefix):
    return max(logs(prefix), default=(None, None))

for key, prefix, pattern in (("oai_log", "oai-harvest-", r"cursor="),
                             ("harvest_log", "harvest-", r"Looked up |OaiRequestInfo\(")):
    stamp, path = newest(prefix)
    if path:
        lines = [l for l in read(path).splitlines()[1:] if re.search(pattern, l)]
        # A spread over the tail, first and last included, to measure the pace.
        if len(lines) > 12:
            lines = [lines[i * (len(lines) - 1) // 11] for i in range(12)]
        out[key] = {"path": path, "start": epoch(stamp, "%Y%m%d_%H%M%S"),
                    "time": os.path.getmtime(path), "lines": [clean(l) for l in lines],
                    "tail": tail(path) if key == "harvest_log" else []}

def pages(path):
    """How many pages an OAI harvest has fetched, and when it got the last one.
    The log is also written when a page is asked for or fails."""
    count, last = 0, b""
    try:
        with open(path, "rb") as f:
            for line in f:
                if b"| status=ok" in line:
                    count, last = count + 1, line
    except OSError:
        pass
    return count, epoch(last[:19].decode("utf-8", "replace"), "%Y-%m-%dT%H:%M:%S")

# Some feeds give no total. How many pages the last finished harvest took is then
# the only measure of how far this one is.
if "oai_log" in out:
    log = out["oai_log"]
    log["pages"], log["last_page"] = pages(log["path"])
    for run in reversed(harvests):
        if not run["end"] or run["end"] > log["start"]:
            continue
        found = [(s, p) for s, p in logs("oai-harvest-")
                 if run["start"] - 60 <= (epoch(s, "%Y%m%d_%H%M%S") or 0) <= run["end"]]
        if found:
            log["last_pages"], log["last_start"] = pages(max(found)[1])[0], run["start"]
        break

for path in glob.glob(os.path.join(os.path.dirname(data), "monthly-batch-*.sh")):
    m = re.search(r"(?m)^HUBS=\((.*)\)", read(path))
    if m and any(path in p["args"] for p in out["procs"]):
        out["batch"] = m.group(1).split()

def aws(*args):
    r = subprocess.run(("aws", "s3") + args, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                       universal_newlines=True, timeout=40)
    # `ls` exits 1 with nothing on stderr when the folder is empty.
    if r.returncode != 0 and r.stderr.strip():
        raise RuntimeError(r.stderr.strip()[-200:])
    return r.stdout

try:
    base = s3 + "/jsonl/"
    names = sorted(m.group(1) for m in re.finditer(r"PRE (\d{8}_\d{6}-[^/\s]+)/", aws("ls", base)))
    out["s3"], usable = [], 0
    newest_here = out["runs"]["jsonl"][-1]["name"] if out["runs"]["jsonl"] else ""
    # Newest first, past any incomplete uploads, until there are two usable
    # snapshots (this run's and the one before) and this run's has been reached.
    for name in reversed(names):
        if usable >= 2 and name < newest_here:
            break
        there, when = {}, None
        for line in aws("ls", base + name + "/").splitlines():
            m = re.match(r"(\S+ \S+)\s+(\d+) (.+)", line)
            if m:
                there[m.group(3)] = int(m.group(2))
                # When it was published. A later takedown rewrites the part
                # files but not _SUCCESS.
                if m.group(3) == "_SUCCESS":
                    when = epoch(m.group(1), "%Y-%m-%d %H:%M:%S")
        # Every file of the box's copy is there. Sizes can differ: a takedown
        # edits the copy in S3. None when the box has no copy to compare.
        local, whole = os.path.join(data, hub, "jsonl", name), None
        if os.path.isdir(local):
            whole = all(f in there
                        for f in os.listdir(local) if f.startswith("part-") or f in ("_SUCCESS", "_MANIFEST"))
        snap = {"name": name, "start": epoch(name[:15], "%Y%m%d_%H%M%S"), "time": when, "whole": whole}
        snap["count"] = manifest(aws("cp", base + name + "/_MANIFEST", "-"))["count"] if "_MANIFEST" in there else None
        out["s3"].insert(0, snap)
        usable += whole is not False
except Exception as e:
    out.pop("s3", None)
    out["s3_error"] = " ".join(str(e).split())[:200]
print("CHECK_INGEST=" + json.dumps(out))
'''


def run_on_box(probe, *args):
    """What a probe found on the box."""
    args = " ".join(shlex.quote(a) for a in args)
    out = ssm_run(f"python3 - {args} <<'CHECK_INGEST_END'\n{probe}\nCHECK_INGEST_END\n",
                  timeout_seconds=180, poll_seconds=3)
    for line in out.splitlines():
        if line.startswith("CHECK_INGEST="):
            return json.loads(line.split("=", 1)[1])
    raise RuntimeError(f"The box sent no result back:\n{out[-500:]}")


def fetch(hub):
    return run_on_box(PROBE, hub, DATA_ROOT, I3_HOME, f"{MASTER}/{s3_prefix(hub)}")


# ---------- formatting ----------
GREEN, YELLOW, RED, DIM, BOLD, RESET = (
    "\033[32m", "\033[33m", "\033[31m", "\033[2m", "\033[1m", "\033[0m")


def c(color, text):
    return f"{color}{text}{RESET}" if sys.stdout.isatty() else text


def fmt_duration(seconds):
    if seconds is None or seconds < 0:
        return "?"
    d, rem = divmod(int(seconds), 86400)
    h, rem = divmod(rem, 3600)
    m, s = divmod(rem, 60)
    if d:
        return f"{d}d {h}h"
    if h:
        return f"{h}h {m}m"
    if m:
        return f"{m}m"
    return f"{s}s"


def fmt_time(epoch):
    # Not %-d and %-I, which Windows doesn't have.
    if not epoch:
        return "unknown"
    t = datetime.fromtimestamp(epoch)
    return f"{t:%b} {t.day} {t.hour % 12 or 12}:{t:%M %p}"


def fmt_day(epoch):
    if not epoch:
        return "unknown date"
    t = datetime.fromtimestamp(epoch)
    return f"{t:%b} {t.day} {t.year}"


def fmt_count(n):
    return "count unknown" if n is None else f"{n:,}"


# ---------- processes ----------
JAVA_STAGE = {"HarvestEntry": "harvest", "MappingEntry": "mapping", "EnrichEntry": "enrichment",
              "JsonlEntry": "jsonl", "IngestRemap": "remap"}
SCRIPT_RE = re.compile(r"^(?:\S*/)?bash (?:\S*/)?([\w-]+\.sh)(?: ([a-z0-9_-]+)(?= |$))?(.*)$")


def find_process(d):
    """What is running for this hub, matched on the exact hub name:
    script (its command), age (seconds), args, stage, stage_age, doing.
    None if nothing is."""
    hub, script, stage, stage_age, doing = d["hub"], None, None, None, ""
    own = None
    for p in d["procs"]:
        args = p["args"]
        m = SCRIPT_RE.match(args)
        if m and m.group(2) == hub:
            name = m.group(1)
            if name == "s3-sync.sh":
                stage, stage_age = "publish", p["age"]
            elif name == "prune-hub-data.sh":
                doing = "deleting old runs from the box"
            # ingest.sh's heartbeat is a copy of itself; the oldest is the run.
            elif script is None or p["age"] > script["age"]:
                script = {"name": name, "args": m.group(3).split(), "age": p["age"]}
            continue
        # The hub's own script, such as tn-delta-ingest.sh, which doesn't name it.
        if m and OWN_SCRIPTS.get(m.group(1)) == hub and hub not in OWN_MONITOR:
            if own is None or p["age"] > own["age"]:
                own = {"name": m.group(1), "args": m.group(3).split(), "age": p["age"]}
            continue
        m = re.search(r"dpla\.ingestion3\.entries\.ingest\.(\w+)", args)
        if m and m.group(1) in JAVA_STAGE and f"--name={hub}" in args.split():
            stage, stage_age = JAVA_STAGE[m.group(1)], p["age"]
        elif re.search(r"dpla\.ingestion3\.utils\.Emailer \S+ " + re.escape(hub) + r"( |$)", args):
            stage, stage_age, doing = "publish", p["age"], "emailing the hub"
        m = re.search(r"aws s3 (?:sync|cp) \S*/data/+" + re.escape(hub) + r"/(harvest|mapping|enrichment)/", args)
        if m:
            doing = f"uploading the {m.group(1)} to S3"
    script = script or own
    if script is None and stage is None:
        return None
    return {"script": script, "stage": stage, "stage_age": stage_age, "doing": doing,
            "age": script["age"] if script else stage_age}


def other_hubs(d):
    """Other hubs with an ingest, harvest or remap running on the box."""
    found = []
    for p in d["procs"]:
        m = SCRIPT_RE.match(p["args"])
        if m and m.group(1) in ("ingest.sh", "harvest.sh", "remap.sh") and m.group(2) not in (None, d["hub"]):
            found.append(m.group(2))
        elif m and m.group(1) == "nara-ingest.sh" and d["hub"] != "nara":
            found.append("nara")
    return sorted(set(found))


HUB_SCRIPTS = ("ingest.sh", "harvest.sh", "remap.sh", "mapping.sh", "enrich.sh", "jsonl.sh", "s3-sync.sh")
# Scripts for one hub, which don't name it on their command line.
OWN_SCRIPTS = {"nara-ingest.sh": "nara", "fix-si.sh": "smithsonian", "tn-delta-ingest.sh": "tn",
               "community-webs-ingest.sh": "community-webs", "community-webs-export.sh": "community-webs"}


def running_hubs(procs):
    """Every hub with a pipeline step running."""
    found = set()
    for p in procs:
        m = SCRIPT_RE.match(p["args"])
        if m and m.group(1) in OWN_SCRIPTS:
            found.add(OWN_SCRIPTS[m.group(1)])
        elif m and m.group(1) in HUB_SCRIPTS and m.group(2):
            found.add(m.group(2))
        m = re.search(r"dpla\.ingestion3\.entries\.ingest\.(\w+)", p["args"])
        name = re.search(r" --name=([a-z0-9_-]+)( |$)", p["args"])
        if m and m.group(1) in JAVA_STAGE and name:
            found.add(name.group(1))
        m = re.search(r"dpla\.ingestion3\.utils\.Emailer \S+ ([a-z0-9_-]+)( |$)", p["args"])
        if m:
            found.add(m.group(1))
    return sorted(found)


# ---------- the run ----------
def last_run(d):
    """The most recent run's folders, {stage: run}, for a hub with nothing
    running: the newest folder, then back through what each was built from."""
    newest = [(r["name"][:15], STAGES.index(s), s, r) for s in STAGES for r in d["runs"][s]]
    if not newest:
        return {}
    _, i, stage, run = max(newest, key=lambda x: x[:2])
    chain = {stage: run}
    for prev in reversed(STAGES[:i]):
        found = [r for r in d["runs"][prev] if r["name"] == run["input"]] if run["input"] else \
                [r for r in d["runs"][prev] if r["end"] and r["name"][:15] <= run["name"][:15]]
        if not found:
            break
        run = chain[prev] = found[-1]
    return chain


def snapshot(d, run):
    """The run's JSONL folder in S3, or None."""
    return next((s for s in d.get("s3") or [] if run and s["name"] == run["name"]), None)


def logged_step(d):
    """The step ingest.sh last printed: a stage, 'publish', or None. Only a log
    written as late as the status file is about the run that status describes."""
    log, status = d.get("log"), d.get("status")
    if not log or (status and log["time"] < status["time"] - 120):
        return None
    m = re.match(r"Step ([1-5])/5", log["step"])
    return (STAGES + ("publish",))[int(m.group(1)) - 1] if m else None


# ---------- harvest progress ----------
def parse_progress(line):
    """(seconds, set, current, total) from one harvest log line, or None."""
    t = re.search(r"(\d{2}):(\d{2}):(\d{2})", line)
    if not t:
        return None
    secs = int(t.group(1)) * 3600 + int(t.group(2)) * 60 + int(t.group(3))
    m = re.search(r"Looked up ([\d,]+) of ([\d,]+)", line)
    if m:
        return secs, "lookups", int(m.group(1).replace(",", "")), int(m.group(2).replace(",", ""))
    m = re.search(r"\| set=(.*?) \| token=(.*?) \| cursor=(\S+) \| total=(\S+)", line)
    if m:
        name, token, cursor, total = m.groups()
        # HathiTrust gives no cursor, but its token has it: ...:500-3594111-...
        tok = re.search(r":(\d+)-(\d+)-", token) or None
        if cursor == "-" and tok and tok.group(2) == total:
            cursor = tok.group(1)
        if cursor.isdigit() and total.isdigit():
            return secs, "" if name == "-" else name, int(cursor), int(total)
        # Digital Commonwealth: ...t(1485939):838750
        tok = re.search(r"t\((\d+)\):(\d+)", token)
        if tok:
            return secs, "" if name == "-" else name, int(tok.group(2)), int(tok.group(1))
    return None


def harvest_progress(d, since):
    """Lines describing how far the harvest is, from the logs of this run."""
    for key in ("oai_log", "harvest_log"):
        log = d.get(key)
        if not log or not log["start"] or log["start"] < since - 60:
            continue
        points = [p for p in map(parse_progress, log["lines"]) if p]
        if not points or not points[-1][3]:
            continue
        _, name, current, total = points[-1]
        points = [p for p in points if p[1] == name and p[2] <= current]
        text = f"{current:,} of {total:,} ({current / total * 100:.0f}%)"
        if name == "lookups":
            text = f"{text} records looked up"
        elif name:
            text = f"{text} of set {name}. Other sets aren't counted here"
        secs = (points[-1][0] - points[0][0]) % 86400
        done = current - points[0][2]
        if secs > 0 and done > 0 and current < total:
            rate = done / secs
            left = "" if not name else " for the lookups" if name == "lookups" else " for this set"
            text += f"\nAbout {fmt_duration((total - current) / rate)} left{left}, at {rate * 3600:,.0f} an hour"
        return text.split("\n")
    return page_progress(d, since)


def page_progress(d, since):
    """For a feed that doesn't say how many records it has: pages fetched so far,
    against the last finished harvest."""
    log = d.get("oai_log")
    if not log or not log["start"] or log["start"] < since - 60 or not log.get("pages"):
        return ["No progress count in this harvest's log"]
    done, before = log["pages"], log.get("last_pages")
    ago = f", the last one {fmt_duration(d['now'] - log['last_page'])} ago" if log.get("last_page") else ""
    lines = [f"{done:,} page{'' if done == 1 else 's'} fetched{ago}. "
             "This feed doesn't say how many there are"]
    if before:
        last = f"The last finished harvest ({fmt_day(log['last_start'])}) took {before:,} pages"
        elapsed = log["time"] - log["start"]
        if done >= before:
            lines.append(f"{last}, so this one should be nearly done")
        else:
            left = f", about {fmt_duration((before - done) * elapsed / done)} left" if elapsed > 0 else ""
            lines.append(f"{last}. If this one is the same size: {done / before * 100:.0f}%{left}")
    return lines


# ---------- report ----------
def row(name, state, count="", extra="", color=None):
    text = f"  {name:<12} {state:<13} {count:>13}   {extra}".rstrip()
    return c(color, text) if color else text


def finished_row(stage, run, prefix=""):
    took = fmt_duration(run["end"] - run["start"]) if run["start"] and run["end"] >= run["start"] else "?"
    return row(stage, prefix or "done", fmt_count(run["count"]), f"finished {fmt_time(run['end'])}, took {took}")


def published_line(d, run):
    """The newest snapshot in S3 other than this run's."""
    if "s3" not in d:
        return f"Last published: couldn't check S3 ({d.get('s3_error', 'no detail')})"
    # One the box still holds in full but S3 doesn't is a failed upload.
    others = [s for s in d["s3"] if s["whole"] is not False and not (run and s["name"] == run["name"])]
    this = snapshot(d, run)
    label = "Published before this" if this and this["whole"] else "Last published"
    if not others:
        return f"{label}: nothing found in S3"
    return f"{label}: {fmt_count(others[-1]['count'])} ({fmt_day(others[-1]['start'])})"


def report_running(d, proc):
    since = d["now"] - proc["age"]
    script = proc["script"] or {"name": "", "args": []}
    mine = {}
    for stage in STAGES:
        runs = [r for r in d["runs"][stage] if r["start"] and r["start"] >= since - 60]
        if runs:
            mine[stage] = runs[-1]
    stage, stage_age, doing = proc["stage"], proc["stage_age"], proc["doing"]
    if stage == "remap":  # mapping, enrichment and JSONL in one process
        done = [s for s in STAGES[1:] if s in mine and mine[s]["end"]]
        stage = next((s for s in STAGES[1:] if s not in done), "jsonl")
        stage_age = d["now"] - mine[stage]["start"] if stage in mine else None

    order = STAGES + ("publish",)
    args = script["args"]
    last = {"--harvest-only": 0, "--mapping-only": 1}
    end = next((n for flag, n in last.items() if flag in args), 4)
    if script["name"] == "harvest.sh":
        end = 0
    elif script["name"] == "remap.sh":
        end = 3
    elif "--skip-s3-sync" in args:
        end = 3
    # What this run began with: anything before it came from an earlier run.
    first = 0
    if "--resume-from" in args and args[-1] != "--resume-from":
        first = order.index(args[args.index("--resume-from") + 1])
    elif script["name"] == "remap.sh" or {"--mapping-only", "--skip-harvest"} & set(args):
        first = 1

    if stage:
        n = order.index(stage)
        headline = f"RUNNING: {'publishing to S3' if stage == 'publish' else stage} (step {n + 1} of 5)"
        if doing:
            headline = f"RUNNING: {doing} (step {n + 1} of 5)"
        if stage_age is not None:
            headline += f", {fmt_duration(stage_age)} so far"
    else:
        # Between two Java processes: the next step is the first without output.
        n = next((i for i, s in enumerate(STAGES) if i >= first and not (s in mine and mine[s]["end"])), 4)
        headline = f"RUNNING: {doing or 'between steps'}"
    lines = [c(YELLOW, headline), f"Started {fmt_time(since)}, {fmt_duration(proc['age'])} ago"]
    if script["name"]:
        named = [] if script["name"] in OWN_SCRIPTS else [d["hub"]]
        lines[-1] += f" ({' '.join([script['name']] + named + args)})"
    lines.append("")
    for i, name in enumerate(STAGES):
        run = mine.get(name)
        if run and run["end"]:
            lines.append(finished_row(name, run))
        elif stage == name:
            before = [r for r in d["runs"][name] if r["end"] and r is not run and r["end"] >= r["start"]]
            extra = f"last time took {fmt_duration(before[-1]['end'] - before[-1]['start'])}" if before else ""
            lines.append(row(name, "running", "", extra, YELLOW))
        elif i < first or (not script["name"] and i < n):
            reused = [r for r in d["runs"][name] if r["end"]]
            lines.append(finished_row(name, reused[-1], "earlier run") if reused else row(name, "earlier run"))
        elif i > end:
            lines.append(row(name, "not in this run", color=DIM))
        else:
            lines.append(row(name, "waiting", color=DIM))
    if stage == "publish":
        lines.append(row("S3 publish", "running", color=YELLOW))
    else:
        lines.append(row("S3 publish", "waiting" if end == 4 else "not in this run", color=DIM))
    if stage == "harvest":
        lines += [""] + ["  " + t for t in harvest_progress(d, since)]
    lines += ["", published_line(d, mine.get("jsonl"))]
    return lines


# What ingest.sh's status file says while it runs.
UNFINISHED = ("preparing", "harvesting", "remapping", "syncing")


def report_idle(d):
    """Nothing is running for the hub: how did its last run end?"""
    chain = last_run(d)
    status = d.get("status") or {}
    state, error, when = status.get("status"), status.get("error") or "", status.get("time") or 0
    ends = [r["end"] or r["start"] or 0 for r in chain.values()]
    newest_output = max(ends) if ends else 0
    if state in ("complete", "failed") and when < newest_output - 600:
        state = error = ""  # something that writes no status has run since
    if not chain and not state:
        return [c(DIM, "NO RUN FOUND: this hub has no output or status on the box"), "", published_line(d, None)]

    tip = max(chain, key=STAGES.index) if chain else None
    jsonl = chain.get("jsonl") if tip == "jsonl" and chain["jsonl"]["end"] else None
    snap = snapshot(d, jsonl)
    published = bool(snap and snap["whole"])
    step = logged_step(d)
    harvest_log = d.get("harvest_log") or {}
    # Failures that leave no output of their own, so the folders found here
    # belong to the run before.
    never_started = bool(re.match(r"(Nothing to harvest|No new delivery|Couldn't pick a delivery)", error))
    left_nothing = never_started or not chain or bool(
        harvest_log.get("start") and harvest_log["start"] > max(r["start"] or 0 for r in chain.values()) + 60)
    if published and state == "failed" and step != "publish" and when > (snap["time"] or 0) + 600:
        left_nothing = True

    notes, show_log = [], False
    if state in UNFINISHED and not (published and (snap["time"] or 0) >= when):
        what = {"harvesting": "harvest", "syncing": "S3 publish"}.get(state, step or "a step after the harvest")
        headline = c(RED, f"STOPPED: ended during {what} without reporting why")
        notes = [f"Last heard from {fmt_time(when)}. Nothing is running for it now."]
        # After a new harvest, the harvest itself is this run's.
        left_nothing = left_nothing or (newest_output < when and
                                        (state == "harvesting" or (state == "remapping" and tip != "harvest")))
        show_log = True
    elif state == "failed" and (left_nothing or not published):
        blocked = jsonl and not left_nothing and (not error or error.startswith("Uniqueness check"))
        if blocked and "s3" not in d:
            headline = c(RED, "BLOCKED: failed a check, so ingest.sh didn't publish it")
        elif blocked:
            headline = c(RED, "BLOCKED: not published")
        if blocked:
            why = error or "The record count dropped more than 5% from the last published run."
            notes = [why, f"To review it: python3 helper_scripts/skip_safety_check.py {d['hub']}"]
            if error:
                notes[-1] = "Likely the harvest fetched the same page repeatedly. Check that before rerunning."
        else:
            if step is None and never_started:
                step = "harvest"
            if step is None and left_nothing:
                step = "harvest" if harvest_log.get("start", 0) and chain and \
                    harvest_log["start"] > newest_output else None
            if step is None and not left_nothing:
                step = next((s for s in STAGES if s not in chain or not chain[s]["end"]), "publish")
            where = {"publish": "publishing to S3", None: "before any step produced output"}.get(step, step)
            headline = c(RED, f"FAILED: {'at ' if step else ''}{where}")
            notes = [error] if error and not re.match(r"Exit \d+$", error) else []
            show_log = not never_started
        notes.append(f"Failed {fmt_time(when)}")
    elif published:
        headline = c(GREEN, f"PUBLISHED: {fmt_count(jsonl['count'])} records, {fmt_time(snap['time'])}")
        if state == "failed" and when >= (snap["time"] or 0):
            notes = [f"A failure was reported after the upload, {fmt_time(when)}: {error or 'no reason given'}"]
    elif jsonl and "s3" not in d:
        headline = c(YELLOW, "FINISHED: couldn't check whether it was published")
    elif jsonl:
        headline = c(YELLOW, "FINISHED, NOT PUBLISHED: " + ("the copy in S3 is incomplete" if snap else
                     "the result is on the box only"))
        notes = ["To publish it, see \"To look at a run before publishing it\" in the README."]
    elif chain[tip]["end"]:
        headline = c(YELLOW, f"FINISHED: stopped after {tip}" +
                     (", as asked" if state == "complete" else ". Nothing later has run"))
    else:
        headline = c(RED, f"STOPPED: {tip} started {fmt_time(chain[tip]['start'])} and didn't finish")
        show_log = True

    lines = [headline] + notes + [""]
    if left_nothing and chain:
        lines.append("The run before it:")
    for stage in STAGES:
        run = chain.get(stage)
        if run and run["end"]:
            lines.append(finished_row(stage, run))
        elif run:
            lines.append(row(stage, "didn't finish", "", f"started {fmt_time(run['start'])}", RED))
        elif chain:
            lines.append(row(stage, "no output", color=DIM))
    if chain:
        if "s3" not in d:
            lines.append(row("S3 publish", "unknown", color=YELLOW))
        elif published:
            lines.append(row("S3 publish", "done", fmt_count(snap["count"]), f"uploaded {fmt_time(snap['time'])}"))
        else:
            lines.append(row("S3 publish", "incomplete" if snap else "not published", color=YELLOW))
    lines += ["", published_line(d, jsonl)]
    if show_log:
        logs = [x for x in (d.get("log"), d.get("harvest_log")) if x and x["tail"] and x["time"] >= when - 600]
        if logs:
            log = max(logs, key=lambda x: x["time"])
            lines += ["", f"End of {log['path']}:"] + [c(DIM, "  " + t) for t in log["tail"]]
        else:
            lines += ["", "No log on the box covers this run. Check #tech-alerts."]
    return lines


def report(d):
    proc = find_process(d)
    if not proc and d["hub"] in OWN_MONITOR and d["hub"] in running_hubs(d["procs"]):
        # A step only its own pipeline has, such as NARA's merge.
        return (f"{c(BOLD, d['hub'])}  {c(YELLOW, 'RUNNING')}: for its progress, "
                f"python3 {OWN_MONITOR[d['hub']]}")
    lines = report_running(d, proc) if proc else report_idle(d)
    lines[0] = f"{c(BOLD, d['hub'])}  {lines[0]}"
    batch, others = d.get("batch") or [], other_hubs(d)
    if not proc and d["hub"] in batch:
        now = [batch.index(h) for h in others if h in batch]
        if now and batch.index(d["hub"]) > max(now):
            lines.insert(1, f"Waiting its turn in the monthly batch, now on {batch[max(now)]}. "
                            "What follows is its last run.")
    if others:
        lines += ["", f"Also running on the box: {', '.join(others)}"]
    if d["hub"] in OWN_MONITOR:
        lines += ["", f"{d['hub']} has its own pipeline. For its other steps: python3 {OWN_MONITOR[d['hub']]}"]
    lines.append(c(DIM, f"Times are {datetime.now().astimezone().tzname()}."))
    return "\n".join(lines)


def report_current():
    """No hub given: whatever is running, or the last ingest attempted."""
    found = run_on_box(FIND, DATA_ROOT, I3_HOME)
    running = running_hubs(found["procs"])
    if not running:
        last = next((h for _, h in found["last"] if HUB_RE.match(h)), None)
        if not last:
            return "No ingest is running, and there's no record of an earlier one on the box."
        return f"No ingest is running. The last one attempted was {last}:\n\n{report(fetch(last))}"
    return "\n\n".join(report(fetch(hub)) for hub in running)


def main():
    parser = argparse.ArgumentParser(description="Check on a DPLA hub ingest.")
    parser.add_argument("hub", nargs="?", help="Hub name (e.g. p2p). Default: whatever is running, "
                                               "or the last ingest attempted.")
    hub = (parser.parse_args().hub or "").strip().lower()
    if hub and not HUB_RE.match(hub):
        sys.exit(f"Invalid hub name: {hub!r}")
    if not INSTANCE_ID:
        sys.exit("INGEST_INSTANCE_ID isn't set. Run helper_scripts/onboarding.py first.")
    try:
        text = report(fetch(hub)) if hub else report_current()
    except RuntimeError as e:
        if "InvalidInstanceId" in str(e):
            sys.exit(f"The ingest box ({INSTANCE_ID}) isn't answering. It may be stopped, "
                     "in which case nothing is running on it.")
        sys.exit(f"Couldn't check the box: {e}")
    print(f"\n{text}\n")


if __name__ == "__main__":
    main()
