"""Check and export raw recovery trials and independent availability probes."""
import csv
import json
import sys
from pathlib import Path

data = Path(sys.argv[1] if len(sys.argv)>1 else "reports/evidence/k8s-recovery")
clients, sessions, steps, windows = [], [], [], []


def check(value, rule):
    if not value:
        raise ValueError(f"{filename.name} line {line}: {rule}")


def write(name, rows):
    if not rows:
        return
    with (data / name).open("w",newline="") as out:
        w = csv.DictWriter(out,fieldnames=list(rows[0]),lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


for filename in sorted(data.glob("*.jsonl")):
    for line, text in enumerate(filename.read_text().splitlines(),1):
        r = json.loads(text)
        if r.get("probe") in ("shake","bystander"):
            events = r["events"]
            check(r.get("ok") and r["faultOK"] and events[-1]["event"]=="done","probe incomplete")
            start, done = events[0]["at"], events[-1]
            if r["mode"]=="kill":
                check(done["exit"]==137 and not done["uidChanged"] and r["reset"][-1]["uidChanged"],"restart")
            elif r["mode"]=="delete":
                check(done["uidChanged"] and len(done["peerConnectMs"])==2,"replacement")
            requests = r["requests"]
            success = 101 if r["probe"]=="shake" else 202
            good = [x for x in requests if x[1]==success]
            unknown = sum(x[1]==0 for x in requests)
            check(good and good[0][0]<0 and good[-1][0]>0,"probe coverage")
            check(all(sum(x[1]==int(c) for x in requests)==n for c,n in r["counts"].items())
                  and sum(r["counts"].values())==len(requests),"probe counts")
            if success==202:
                sql = r["sql"]
                check(sql["rows"]==sql["accepted"]==len(good) and not unknown and not any(
                    sql[k] for k in ("unknown","mismatch","missing","duplicates")),"bystander writes")
                check(sorted(x[3] for x in good)==list(range(1, len(good)+1)),"bystander sequence")
            if r["mode"]=="cut":
                isolated = next(e["at"] for e in events if e.get("ready")=="011")
                restored = next(e["at"] for e in events if e["event"]=="restore")
                fallback = [x for x in requests if isolated+250<=start+x[0]<restored]
                check(any(x[0]<0 and x[3]==0 for x in good) and fallback and
                      all(x[1]==101 and x[3] in (1,2) for x in fallback),"cut fallback")
            changes = [e for e in events if e.get("node")==2]
            def elapsed(name):
                return "/".join(str(e["at"]-start) for e in changes if e["event"]==name)
            windows.append(dict(file=filename.name,line=line,build=r["build"],probe=r["probe"],mode=r["mode"],
                round=r["round"],startedMs=start,sent=len(requests),success=len(good),unknown=unknown,
                refused=len(requests)-len(good)-unknown,maxSuccessMs=max(x[2] for x in good),
                windows=json.dumps(r["refusedWindowsMs"]),ring2=elapsed("ring"),connected2=elapsed("connected"),
                blocked2=elapsed("blocked"),writable2=elapsed("writable")))
            continue
        if "kind" not in r or "events" not in r:
            continue
        check(r.get("ok"), "incomplete trial")
        done = r["events"][-1]
        check(done["event"]=="done","missing lifecycle evidence")
        if r["kind"] == "reset":
            check(done["uidChanged"],"restart backoff not reset")
            continue
        check(r["faultOK"], "fault missed")
        before = r["events"][0]
        key = dict(file=filename.name,line=line,build=r["build"],case=r["kind"],round=r["round"])
        recovery = r["recovery"]
        check(recovery["sessions"]==1 and not recovery["lost"] and not recovery["missing"],"incomplete recovery")
        check(len(recovery["clients"])==3,"missing client")
        check(recovery["session"]==list(map(max,zip(*recovery["clients"]))),"client omitted")
        sql = r["sql"]
        check(sql["accepted"]==sql["rows"]>0 and
              not any(sql[k] for k in ("unknown","mismatch","duplicates","missing")), "SQL or identity mismatch")
        check(len(r["dom"])==2 and all(d["shown"]==sql["rows"] and not d["bad"] and
              not d["duplicates"] and not d["missing"] for d in r["dom"]),"browser mismatch")
        check(not r["peerDrops"] or r["kind"]=="db","healthy peer removed")
        for name,(ack,receive,history) in zip(("web0","web1","protocol"),recovery["clients"]):
            check(all(r["cut"] <= value <= 90000 for value in (ack,receive,history)), "outside window")
            clients.append(dict(**key,client=name,ack=ack,receive=receive,history=history))
        ack,receive,history = recovery["session"]
        extra = r.get("extra",[])
        refused = sum(r["refused"].values()) + sum(len(u["rejected"]) for u in r["web"])
        refused += sum(sum(x["refused"].values()) for x in extra)
        channels = r["channels"]
        check(channels["idle"]==channels["reconnectedIdle"],"idle connections missing")
        if "firstIdle" in channels:
            check(len(channels["firstIdle"])==channels["idle"] and None not in channels["firstIdle"],
                  "unknown first reconnect outcome")
        sessions.append(dict(**key,startedMs=before["at"],durationMs=r["duration"],cut=r["cut"],
            ack=ack,receive=receive,history=history,sessions=1,lost=recovery["lost"],confirmed=sql["accepted"],
            rejectedAttempts=refused,timeouts=r["attemptTimeouts"]+sum(x["timeouts"] for x in extra),
            unknownOnClose=r["unknownAtDisconnect"],unknownFinal=sql["unknown"],gap=r["breakGap"],
            peak100=channels["peak100"],attempts=len(channels["attempts"]),notices=channels["notified"],
            peerDrops=r["peerDrops"]))
        if "kill" in r["kind"]:
            check(done["exit"]==137,"unexpected crash exit")
        if done["uidChanged"]:
            check(before["oldIP"]!=done["newIP"] and len(done["peerConnectMs"])==2,"reconnection evidence")
        if "steps" in r:
            s = r["steps"]
            check(s["gateToStop"]+s["stopToLoss"]+s["lossToChange"]+s["changeToReady"]+
                  s["readyToAck"]==s["blocked"],"handoff breakdown")
            check(s["first"]-s["previous"]==r["breakGap"],"ack gap")
            check(done["signalSeen"]==done["drainSeen"]==("term" in r["kind"]), "wrong signal")
            steps.append(dict(**key,**s))

write("clients.csv",clients)
write("sessions.csv",sessions)
write("ownership.csv",steps)
write("windows.csv",windows)
print(len(clients), "client samples,", len(sessions), "session checks,", len(steps), "handoffs,",
      sum(r["confirmed"] for r in sessions), "confirmation checks including repeated history")
if windows:
    print(len(windows), "availability probes,", sum(r["sent"] for r in windows), "requests")
