#!/usr/bin/env python3
"""Offline tests for scripts/mississippi/msharvest.py and msrefresh.py.

No network: the Primo API is replaced by in-memory answers, and every file the
scripts write goes to a temporary MS_DIR. Covers what makes a run safe to stop
and start again -- the planning frontier, buckets left outstanding until every
row has come back, empty answers asked again, and the order in which a result
and the id that vouches for it reach disk.

Usage: python3 scripts/tests/test-mississippi-scripts.py
"""

import importlib.util
import io
import json
import os
import pathlib
import sys
import tempfile

repo = str(pathlib.Path(__file__).resolve().parents[2])
d = pathlib.Path(tempfile.mkdtemp(prefix="ms-test-"))
os.environ["MS_PRIMO_API_KEY"] = "x"
os.environ["MS_DIR"] = str(d)
FAILED = []


def ok(c, msg):
    print(("[PASS] " if c else "[FAIL] ") + msg.splitlines()[0][:110])
    if not c:
        FAILED.append(msg)


def load(name):
    spec = importlib.util.spec_from_file_location(
        name, f"{repo}/scripts/mississippi/{name}.py"
    )
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


h = load("msharvest")
h.REST = 0
h.WORKERS = 2
h.notify = lambda t: None
# --- plan: interrupt mid-expansion, resume must reach the unfinished children
titles = {
    "a": 2000,
    "ab": 300,
    "ac": 400,
    "b": 10,
}  # 'a' has to be split; ab, ac and b are leaves
h.count = lambda p: titles.get(p, 0)
h.CHARS = list("abc")
# simulate an interrupted run: 'a' seen and expanded, children not yet probed
h.PROBED.write_text(
    json.dumps(
        {
            "buckets": {},
            "seen": ["a"],
            "unsplittable": [],
            "pending": [
                ["aa", 1],
                ["ab", 1],
                ["ac", 1],
                ["a a", 1],
                ["a b", 1],
                ["a c", 1],
                ["b", 0],
                ["c", 0],
            ],
        }
    )
)
b, u = h.plan()
ok(
    b == {"ab": 300, "ac": 400, "b": 10},
    f"resume reaches the children of an expanded prefix: {b}",
)
h.PROBED.write_text(json.dumps({"buckets": {}, "seen": ["a"], "unsplittable": []}))
b, u = h.plan()
ok(
    b == {"ab": 300, "ac": 400, "b": 10},
    f"a checkpoint with no frontier is replanned from scratch: {b}",
)
ok(
    "pending" in json.loads(h.PROBED.read_text())
    and json.loads(h.PROBED.read_text())["pending"] == [],
    "a finished plan checkpoints an empty frontier",
)


# --- harvest: a bucket that comes back short is not marked done
def doc(i):
    return {"pnx": {"control": {"recordid": [f"alma{i}"]}}}


pages = {
    ("ab", 0): [doc(i) for i in range(100)],
    ("ab", 100): [doc(i) for i in range(100, 200)],
    ("ab", 200): [doc(i) for i in range(200, 300)],
    ("ac", 0): [doc(i) for i in range(1000, 1100)],
    ("ac", 100): None,
    ("b", 0): [doc(i) for i in range(2000, 2010)],
}
asked = []


def call(params, tries=4):
    key = (params["q"].split(",")[-1], int(params["offset"]))
    asked.append(key)
    v = pages.get(key, [])
    live = {
        "ab": 300,
        "ac": 400,
        "b": len(pages[("b", 0)]),
    }  # the bucket's size, as info.total reports it
    return None if v is None else {"docs": v, "info": {"total": live[key[0]]}}


h.call = call
seen, stats = h.harvest(b)
done = set(h.DONE.read_text().split())
ok(
    done == {"ab", "b"},
    f"complete buckets are done, the failed one is not: {sorted(done)}",
)
ok(("ab", 300) not in asked, "no request past the rows a bucket is known to hold")
ok(
    stats["short"] == 1 and len(seen) == 410,
    f"short bucket counted and its rows kept: {stats} {len(seen)}",
)
pages[("ac", 100)] = [doc(i) for i in range(1100, 1200)]
pages[("ac", 200)] = [doc(i) for i in range(1200, 1300)]
pages[("ac", 300)] = [doc(i) for i in range(1300, 1400)]
seen, stats = h.harvest(b)
ok(
    len(seen) == 710 and set(h.DONE.read_text().split()) == {"ab", "ac", "b"},
    f"the next run finishes it: {len(seen)}",
)
pages[("b", 0)] = [doc(i) for i in range(2000, 2008)]  # two fewer than planned
h.DONE.write_text("ab\nac\n")
seen, stats = h.harvest(b)
ok(
    "b" in h.DONE.read_text().split() and stats["short"] == 0,
    "a bucket that shrank since the plan still completes",
)
pages[("ab", 300)] = [doc(i) for i in range(300, 400)]
pages[("ab", 400)] = [doc(i) for i in range(400, 500)]
_call = h.call


def call2(params, tries=4):
    d = _call(params, tries)
    if d and params["q"].endswith(",ab"):
        d["info"]["total"] = 520
    return d


h.call = call2
h.DONE.write_text("ac\nb\n")
seen, stats = h.harvest(b)
ok(
    "ab" not in h.DONE.read_text().split() and stats["over"] == 1,
    f"a bucket grown past the ceiling stays outstanding: {stats}",
)
h.call = _call
# --- msrefresh
r = load("msrefresh")
r.REST = 0
r.notify = lambda t: None
answers = {}


class Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *a):
        pass


def urlopen(url, timeout=0):
    u = url if isinstance(url, str) else url.full_url
    for k, v in answers.items():
        if f"contains%2C{k}&" in u:
            a = v.pop(0) if len(v) > 1 else v[0]
            return Resp(json.dumps({"docs": a}).encode())
    return Resp(json.dumps({"docs": [], "info": {"total": 2}}).encode())


r.urllib.request.urlopen = urlopen
answers = {"1": [[], [doc(1)]], "2": [[]], "3": [[doc(9)]]}
ok(r.lookup("alma1")[1] == "ok", "an empty answer is asked again and the record found")
ok(r.lookup("alma2")[1] == "gone", "an id empty on every attempt is gone")
ok(r.lookup("alma3")[1] == "gone", "other records and not this one is gone")
answers = {"4": [[doc(100 + i) for i in range(r.ROWS)]]}
ok(
    r.lookup("alma4")[1] == "error",
    "a full page of other records is not settled as gone",
)
r.SEED.write_text("alma1\nalma2\nalma5\n")
r.DONE.write_text("alma1\nalma2\n")
r.DEAD.write_text("alma2\n")
answers = {"5": [[doc(5)]]}
r.universe = lambda: 2
r.main()
log = r.LOG.read_text()
ok(
    "resolved 2 vs universe 2 -> COMPLETE" in log,
    "a resumed run counts earlier matches, not earlier gone ids: "
    + log.strip().splitlines()[-1],
)
r.universe = lambda: None
r.DONE.write_text("alma1\nalma2\nalma5\n")
r.main()
ok(
    "universe unknown" in r.LOG.read_text().splitlines()[-1],
    "an unreadable universe is reported, not formatted",
)


# --- the order results reach disk: what refresh.done vouches for is there first
class Spy(io.StringIO):
    def __init__(self, name, order):
        super().__init__()
        self.name_, self.order = name, order

    def write(self, t):
        self.order.append(("write", self.name_, t.strip()[:12]))
        return super().write(t)

    def flush(self):
        self.order.append(("flush", self.name_, ""))
        return super().flush()

    def close(self):
        pass


order = []
real_open = pathlib.Path.open


def spy_open(self, mode="r", *a, **k):
    if mode == "a" and self.name in (
        "refresh.jsonl",
        "refresh.done",
        "refresh-dead.txt",
    ):
        return Spy(self.name, order)
    return real_open(self, mode, *a, **k)


pathlib.Path.open = spy_open
for f in (r.DONE, r.DEAD, r.OUT):
    if f.exists():
        f.unlink()
r.SEED.write_text("alma1\nalma2\n")
r.WORKERS = 1
answers = {"1": [[doc(1)]], "2": [[]]}
r.universe = lambda: 1
r.main()
pathlib.Path.open = real_open


def before(first, second):
    return (
        first in order and second in order and order.index(first) < order.index(second)
    )


ok(
    before(("flush", "refresh.jsonl", ""), ("write", "refresh.done", "alma1")),
    "a matched id's document is flushed before the id is marked done",
)
ok(
    before(("flush", "refresh-dead.txt", ""), ("write", "refresh.done", "alma2")),
    "a gone id is flushed to the gone list before it is marked done",
)

print(f"\n{len(FAILED)} failed")
sys.exit(1 if FAILED else 0)
