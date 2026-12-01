#!/usr/bin/env python3
"""
Per-id refresh AND coverage verification for Mississippi.

This is the measurement, not just a data pull. The union of the March and
September id lists (138,970) exceeds the live universe (~138,818), but set SIZE
proves nothing about set MEMBERSHIP: the union carries March ids that may since
have been withdrawn, so an excess and a deficit can coexist and cancel out. Only
resolving every id tells us which.

  resolved ~= universe  -> coverage is genuinely complete
  resolved <  universe  -> the difference is a real deficit still to discover

Retrieval uses `any,contains,<bare MMS number>` -- rid,exact returns 0 on this
view even for records the API just handed back, and the `alma` prefix breaks the
keyword match. Verified 20/20 exact single matches, 8.8/s at 6 workers.
"""
import json, os, queue, re, sys, threading, time, urllib.parse, urllib.request
from pathlib import Path

# The key lives in i3.conf (mississippi.harvest.apiKey); export it before running:
#   export MS_PRIMO_API_KEY=...
KEY=os.environ.get("MS_PRIMO_API_KEY") or sys.exit("Set MS_PRIMO_API_KEY (mississippi.harvest.apiKey in i3.conf)")
API="https://api-na.hosted.exlibrisgroup.com/primo/v1/search"
VIEW={"vid":"01USM_INST:MDL","tab":"MDL","scope":"MDL","lang":"eng"}
WORKERS=6; REST=0.4; RETRIES=4
ROWS=10   # rows per lookup: a keyword search on the number can match other records too

D=Path(os.environ.get("MS_DIR","/home/ec2-user/mississippi-2026"))   # same override as msharvest.py
SEED=D/"union-ids.txt"; OUT=D/"refresh.jsonl"; DONE=D/"refresh.done"
DEAD=D/"refresh-dead.txt"; LOG=D/"refresh.log"

def log(m):
    line=f"[{time.strftime('%H:%M:%S')}] {m}"
    print(line, flush=True)
    with LOG.open("a") as fh: fh.write(line+"\n")

def notify(text):
    c=Path("/home/ec2-user/.getty-slack")
    if not c.exists(): return
    env=dict(l.split("=",1) for l in c.read_text().splitlines() if "=" in l and not l.startswith("#"))
    t,u=env.get("SLACK_BOT_TOKEN","").strip(), env.get("SLACK_ALERT_USER_ID","").strip()
    if not (t and u): return
    try:
        urllib.request.urlopen(urllib.request.Request(
            "https://slack.com/api/chat.postMessage",
            data=json.dumps({"channel":u,"text":text}).encode(),
            headers={"Authorization":"Bearer "+t,"Content-type":"application/json"}),timeout=20).read()
    except Exception: pass

def num(n):
    """A count for a message, or 'unknown' when the request for it failed."""
    return f"{n:,}" if isinstance(n,int) else "unknown"

def universe():
    p=dict(VIEW); p.update({"apikey":KEY,"q":"any,contains,**","limit":"1","offset":"0"})
    try:
        with urllib.request.urlopen(API+"?"+urllib.parse.urlencode(p),timeout=60) as r:
            return json.loads(r.read()).get("info",{}).get("total")
    except Exception: return None

def lookup(rid):
    """(doc, status) where status is ok | gone | error.

    An empty result is asked for again: the endpoint returns 200 with docs:[]
    intermittently, and believing the first one would mark a live id gone for
    good. Only an id that comes back empty on every attempt is gone."""
    bare=rid[4:] if rid.startswith("alma") else rid
    p=dict(VIEW); p.update({"apikey":KEY,"q":f"any,contains,{bare}","limit":str(ROWS),"offset":"0"})
    url=API+"?"+urllib.parse.urlencode(p)
    empties=0; failed=False
    for a in range(RETRIES):
        # A short flat pause after an empty answer; the growing one is for errors.
        if a: time.sleep(REST*8*a if failed else REST*4)
        failed=False
        try:
            with urllib.request.urlopen(url,timeout=60) as r: body=r.read()
            time.sleep(REST)
            d=json.loads(body)
            docs=d.get("docs") or []
            for doc in docs:
                got=(((doc.get("pnx") or {}).get("control") or {}).get("recordid") or [""])[0]
                if got==rid: return doc,"ok"
            # Fewer rows than asked for is every match, and this id is not one
            # of them. A full page may have it further down: not settled.
            if docs: return (None,"gone") if len(docs)<ROWS else (None,"error")
            empties+=1
        except Exception:
            failed=True
    return (None,"gone") if empties==RETRIES else (None,"error")

def main():
    uni=universe()
    if not SEED.exists(): sys.exit(f"No seed at {SEED}: one id per line, e.g. the distinct recordids of harvest.jsonl")
    ids=[l.strip() for l in SEED.read_text().splitlines() if l.strip()]
    done=set(DONE.read_text().split()) if DONE.exists() else set()
    # DONE holds every id settled by an earlier run, matched or gone. Only the
    # matched ones are live records, so they alone count towards `resolved`.
    gone_before=set(DEAD.read_text().split()) if DEAD.exists() else set()
    matched_before=len(done-gone_before)
    todo=[i for i in ids if i not in done]
    log(f"seed={len(ids):,} done={len(done):,} todo={len(todo):,} universe={uni}")
    notify(f":mag: Mississippi per-id verification started: {len(todo):,} ids to resolve "
           f"against a live universe of {num(uni)}. This is the test of whether coverage is real.")
    work=queue.Queue()
    for i in todo: work.put(i)
    st={"ok":0,"gone":0,"error":0}
    lk=threading.Lock(); t0=time.time()
    of=OUT.open("a"); df=DONE.open("a"); xf=DEAD.open("a")
    def w():
        while True:
            try: rid=work.get_nowait()
            except queue.Empty: return
            doc,status=lookup(rid)
            with lk:
                st[status]+=1
                # DONE is what a resumed run trusts, so what it vouches for is
                # flushed first: a record's document, or an id's place on the
                # gone list. Stopped in between, the id is simply looked up again.
                if status=="ok": of.write(json.dumps(doc)+"\n"); of.flush(); df.write(rid+"\n")
                elif status=="gone": xf.write(rid+"\n"); xf.flush(); df.write(rid+"\n")
                n=sum(st.values())
                if n%2000==0:
                    df.flush()
                    rate=n/max(1e-9,time.time()-t0)
                    log(f"  {n:,}/{len(todo):,} ok={st['ok']:,} gone={st['gone']:,} "
                        f"err={st['error']} {rate:.1f}/s eta={(len(todo)-n)/max(rate,1e-9)/3600:.1f}h")
    ts=[threading.Thread(target=w,daemon=True) for _ in range(WORKERS)]
    [t.start() for t in ts]; [t.join() for t in ts]
    of.close(); df.close(); xf.close()
    resolved=st["ok"]+matched_before
    el=(time.time()-t0)/3600
    log(f"DONE resolved={st['ok']:,} gone={st['gone']:,} errors={st['error']} in {el:.1f}h")
    uni2=universe()
    verdict=("universe unknown, nothing to compare against" if not uni2 else
             "COMPLETE" if resolved>=uni2 and not st["error"] else
             f"DEFICIT {max(uni2-resolved,0):,}")
    log(f"VERDICT: resolved {resolved:,} vs universe {num(uni2)} -> {verdict}")
    notify(f":checkered_flag: Mississippi verification done.\n"
           f"Resolved *{resolved:,}* live records; *{st['gone']:,}* seed ids no longer exist; "
           f"{st['error']} errors.\nLive universe {num(uni2)} -> *{verdict}*")

if __name__=="__main__": main()
