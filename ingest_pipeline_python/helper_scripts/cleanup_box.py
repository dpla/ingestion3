#!/usr/bin/env python3
"""Free up disk on the ingest EC2. Always shows what would go, then asks.

  --auto     Every hub's old runs. Keeps the newest 2 complete runs per step
             (NARA: 1), and deletes older ones once every file is in S3, uploading
             harvest/mapping/enrichment runs that aren't there yet (not NARA's).
             Deletes unfinished runs. Also lists the biggest leftovers that aren't
             runs, which it never deletes.
  --manual   Lists the biggest things on the box; you pick what to delete by number.
             Use it for leftovers, or for a bad run (--hub).

Nothing is ever deleted from S3. Neither mode deletes while an ingest is running.

Usage (from ingest_pipeline_python/):
    python3 helper_scripts/cleanup_box.py --auto [--keep N]
    python3 helper_scripts/cleanup_box.py --manual [--hub <hub>] [--top N]

The work is done on the box by scripts/cleanup-box.sh, from the box's checkout.
"""

import argparse
import base64
import gzip
import os
import re
import shlex
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from hub_conf import REPO_PATH, ssm_run  # noqa: E402

HUB_RE = re.compile(r"^[a-z0-9_-]+$")
WOULD = ("WOULD DELETE", "WOULD SYNC + DELETE")
DATA = "/home/ec2-user/data/"
MARK = "CLEANUP_BOX_OUTPUT "


def size(kb):
    gb = kb / 1024 / 1024
    return f"{gb:,.1f} GB" if gb >= 0.1 else f"{kb / 1024:,.0f} MB"


def short(path):
    return path[len(DATA):] if path.startswith(DATA) else path


def positive(text):
    if not re.fullmatch(r"[1-9][0-9]*", text):
        raise argparse.ArgumentTypeError("needs a whole number of 1 or more")
    return int(text)


def box(*args):
    return " ".join(["bash", "scripts/cleanup-box.sh"] + [shlex.quote(str(a)) for a in args])


def run_box(*args):
    """Run cleanup-box.sh and return (exit code, output). The output is sent
    back compressed because SSM cuts it off at 24,000 characters."""
    out = ssm_run(
        f"cd {REPO_PATH} || exit 1\n"
        "[ -f scripts/cleanup-box.sh ] || { echo 'cleanup-box.sh is not on the box yet: run 2_preflight.py to update it' >&2; exit 1; }\n"
        f"out=$({box(*args)} 2>&1); rc=$?\n"
        f"echo \"{MARK}$rc $(printf '%s' \"$out\" | gzip -c | base64 | tr -d '\\n')\"",
        timeout_seconds=1800,
    )
    line = next((l for l in out.splitlines() if l.startswith(MARK)), None)
    if line is None:
        raise RuntimeError(f"Unexpected output from the box:\n{out}")
    _, rc, data = line.split(" ", 2)
    try:
        return int(rc), gzip.decompress(base64.b64decode(data)).decode("utf-8", "replace")
    except (ValueError, OSError, EOFError) as e:
        raise RuntimeError(f"The box's output was cut off ({e}). Try a smaller --top or --hub.")


def run_box_in_background(*args, only=None, poll_seconds=15):
    """For deletes, which can include long uploads: runs on even if this
    terminal closes. `only` is the list of runs auto may delete. Returns
    (exit code, output)."""
    log = f"{REPO_PATH}/logs/cleanup-box-{time.strftime('%Y%m%d_%H%M%S')}.log"
    command = box(*args)
    if only is not None:
        packed = base64.b64encode(gzip.compress("\n".join(only).encode())).decode()
        command += f' --only "$(echo {packed} | base64 -d | gunzip)"'
    job = f"{command} > {log} 2>&1; echo $? > {log}.exitcode"
    # Try the log and the marker's folder first: with a full disk the delete would
    # run but never report back
    started = ssm_run(
        f"cd {REPO_PATH} && mkdir -p logs && echo starting > {log} && [ -s {log} ] "
        "|| { echo CANNOT_WRITE; exit 0; }\n"
        f"nohup setsid bash -c {shlex.quote(job)} </dev/null >/dev/null 2>&1 &\n"
        "echo PID $!")
    m = re.search(r"^PID (\d+)$", started, re.M)
    if "CANNOT_WRITE" in started:
        raise RuntimeError(f"Nothing was deleted: can't write {log} on the box. "
                           "If the disk is completely full, free a little space by hand first.")
    if not m:
        raise RuntimeError(f"Couldn't tell whether the delete started. Check {log} on the box.")
    # The marker is read again once the process is gone, in case it finished in between
    marker = f"cat {log}.exitcode 2>/dev/null"
    poll = f"{marker} || {{ kill -0 {m[1]} 2>/dev/null && echo RUNNING; }} || {marker} || true"
    print(f"\n  Running on the box. It carries on if you close this. Log:\n  {log}")
    while True:
        time.sleep(poll_seconds)
        state = ssm_run(poll).strip()
        if state.isdigit():
            break
        if state != "RUNNING":
            raise RuntimeError("The delete stopped without reporting a result, so some of it may have "
                               f"been done. Check {log} on the box, then run this again.")
        print("  ...still working")
    return int(state), ssm_run(f"tail -n 150 {log}")


def disk():
    parts = ssm_run("df -h /home/ec2-user | tail -1").split()
    return f"{parts[3]} free of {parts[1]} ({parts[4]} used)"


def rows(out, columns):
    return [r for r in (l.split("\t") for l in out.splitlines()) if len(r) == columns]


def parse_list(out):
    """`list` output as dicts, biggest first."""
    return [
        {"kb": int(kb), "kind": kind, "hub": hub, "flags": flags.split(","), "when": when, "path": path}
        for kb, kind, hub, flags, when, path in rows(out, 6) if kb.isdigit()
    ]


def describe(item):
    """Plain-English S3 state and warnings for one listed item."""
    f = item["flags"]
    if item["kind"] == "other":
        return "not a pipeline run; S3 not checked"
    s3 = {"in-s3": "in S3", "partly-in-s3": "ONLY PARTLY IN S3", "not-in-s3": "NOT IN S3",
          "s3-unknown": "COULDN'T CHECK S3"}
    notes = [text for flag, text in s3.items() if flag in f]
    if "incomplete" in f:
        notes.append("unfinished")
    if "newest-here" in f:
        notes.append("newest on the box")
    if "published" in f:
        notes.append("the one the indexer uses")
    return ", ".join(notes)


def parse_picks(text, count):
    """'1,3-5' -> [1, 3, 4, 5]. Raises ValueError for anything not on the list."""
    picks = set()
    for part in text.replace(",", " ").split():
        m = re.fullmatch(r"(\d+)(?:-(\d+))?", part)
        if not m:
            raise ValueError(f"'{part}' isn't a number or a range like 3-5")
        first, last = int(m[1]), int(m[2] or m[1])
        if not 1 <= first <= last <= count:
            raise ValueError(f"'{part}' isn't on the list (1-{count})")
        picks.update(range(first, last + 1))
    return sorted(picks)


def confirm_delete():
    return input("  Type 'delete' to go ahead, or press Enter to cancel: ").strip().lower() == "delete"


def checked(rc, out, found):
    """Stop if the box script failed without producing anything usable."""
    if rc != 0 and not found:
        sys.exit(f"  [BAD] The box couldn't do that:\n{out.strip()}")


def auto(keep):
    print("\n  Checking every hub's runs against S3. This can take several minutes...")
    rc, out = run_box("auto", "--dry-run", "--keep", keep)
    plan = [r for r in rows(out, 4) if r[0] in WOULD]
    notes = [r[1] for r in rows(out, 2) if r[0] == "NOTE"]
    checked(rc, out, plan or notes)

    if plan:
        print("\n  Would be deleted:\n")
        for action, kb, path, why in sorted(plan, key=lambda r: -int(r[1] or 0)):
            why = "uploaded to S3 first" if action == WOULD[1] else why
            print(f"  {size(int(kb or 0)):>10}  {short(path)}  ({why})")
        print(f"\n  Total: {size(sum(int(r[1] or 0) for r in plan))}")
    else:
        print("\n  No old runs to delete.")
    if notes:
        print("\n  Kept, worth a look:")
        for note in notes:
            print(f"    {note}")

    rc, out = run_box("list", "--others", "--top", 15)
    leftovers = parse_list(out)
    if rc != 0:
        print(f"\n  Couldn't list the leftovers:\n{out.strip()}")
    elif leftovers:
        print("\n  Biggest leftovers that aren't runs. --auto never deletes these; use --manual:")
        for item in leftovers:
            print(f"  {size(item['kb']):>10}  {short(item['path'])}  ({item['when']})")

    if not plan:
        return 0
    print("\n  Deleting from the box is permanent. Finished runs stay in S3; unfinished ones are gone for good.")
    if not confirm_delete():
        print("  Cancelled. Nothing was deleted.")
        return 0
    rc, out = run_box_in_background("auto", "--keep", keep, only=[r[2] for r in plan])
    done = [r for r in rows(out, 4) if r[0] in ("DELETED", "SYNCED + DELETED")]
    for r in done:
        print(f"  {r[0]}: {short(r[2])}")
    if rc != 0 or not done:
        print(f"\n  [CAUTION] Not everything went through. The box said:\n{out.strip()}")
    return rc


def manual(hub, top):
    print("\n  Finding the biggest things on the box. This can take a few minutes...")
    args = ["list", "--top", top] + (["--hub", hub] if hub else [])
    rc, out = run_box(*args)
    items = parse_list(out)
    checked(rc, out, items)
    if not items:
        print("  Nothing found." + (f" Is '{hub}' the i3.conf name?" if hub else ""))
        return 0

    print()
    for n, item in enumerate(items, 1):
        print(f"  {n:>3}. {size(item['kb']):>10}  {short(item['path'])}")
        print(f"       {item['when']}; {describe(item)}")

    while True:
        text = input("\n  Numbers to delete (like 1,3-5), or press Enter to quit: ").strip()
        if not text:
            print("  Nothing was deleted.")
            return 0
        try:
            picks = [items[n - 1] for n in parse_picks(text, len(items))]
        except ValueError as e:
            print(f"  {e}")
            continue
        if picks:
            break

    print("\n  You picked:\n")
    for item in picks:
        print(f"  {size(item['kb']):>10}  {short(item['path'])}  ({describe(item)})")
    print(f"\n  Total: {size(sum(i['kb'] for i in picks))}")
    if any(i["kind"] == "other" or "in-s3" not in i["flags"] for i in picks):
        print("\n  [CAUTION] Some of these aren't confirmed in S3. This may be the only copy.")
    if any("published" in i["flags"] for i in picks):
        print("\n  [CAUTION] The indexer uses the S3 copy of a JSONL you picked. Deleting it here\n"
              "            doesn't unpublish it: for a bad run, the S3 copy has to be removed too.")
    print("\n  Deleting from the box is permanent.")
    if not confirm_delete():
        print("  Cancelled. Nothing was deleted.")
        return 0
    rc, out = run_box_in_background("delete", *[i["path"] for i in picks], poll_seconds=5)
    print("\n" + out.strip().replace("\t", ": "))
    return rc


def main(argv=None):
    ap = argparse.ArgumentParser(description="Free up disk on the ingest EC2. Shows what would go, then asks.")
    mode = ap.add_mutually_exclusive_group(required=True)
    mode.add_argument("--auto", action="store_true", help="every hub's old runs, by the prune rules")
    mode.add_argument("--manual", action="store_true", help="list the biggest things and pick what to delete")
    ap.add_argument("--keep", type=positive, help="--auto: complete runs to keep per step (default 2; NARA always 1)")
    ap.add_argument("--hub", help="--manual: only this hub (its i3.conf name)")
    ap.add_argument("--top", type=positive, help="--manual: how many to list (default 40)")
    args = ap.parse_args(argv)
    if args.auto and (args.hub or args.top):
        ap.error("--hub and --top go with --manual")
    if args.manual and args.keep:
        ap.error("--keep goes with --auto")
    if args.hub and not HUB_RE.match(args.hub):
        ap.error("--hub needs the hub's i3.conf name")

    print(f"  Disk: {disk()}")
    rc = auto(args.keep or 2) if args.auto else manual(args.hub, args.top or 40)
    print(f"\n  Disk: {disk()}")
    return rc


if __name__ == "__main__":
    try:
        sys.exit(main())
    except RuntimeError as e:
        sys.exit(f"  [BAD] {e}")
    except KeyboardInterrupt:
        sys.exit("\n  Stopped. If a delete had already started, it carries on on the box.")
