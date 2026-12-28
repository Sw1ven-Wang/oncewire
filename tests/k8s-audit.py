"""Check the raw trial records and export one row per client and conversation."""
import csv
import json
import sys
from pathlib import Path

data = Path(sys.argv[1] if len(sys.argv)>1 else "reports/evidence/k8s-recovery")
clients, sessions, steps = [], [], []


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
print(len(clients), "client samples,", len(sessions), "session checks,", len(steps), "handoffs,",
      sum(r["confirmed"] for r in sessions), "confirmation checks including repeated history")
