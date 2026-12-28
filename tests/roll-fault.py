"""Faults are available only to this test, never to the release command."""
import json
from pathlib import Path
import sys
import time
import subprocess as sp

sys.path.insert(0, str(Path("deploy/k8s")))
import lab
import roll
from roll import need, inventory, emit, view, sql, schema, PODS, SLOTS, live, kube

lab.verify()
mode=sys.argv[1]


def wrong_image(i, tag, floor):
    old=inventory()[i]
    patch=[
        dict(op="replace",path="/spec/template/spec/containers/0/image",value=tag),
        dict(op="replace",path="/spec/template/spec/containers/0/env/1/value",value=str(floor))]
    kube("patch","statefulset",SLOTS[i],"--type=json","-p",json.dumps(patch))
    roll.delete(i,old["uid"])
    emit("replace",slot=i,image=tag,floor=floor)


def excluded(i, reason):
    # The excluded server stays live. Both other nodes must converge before
    # the test can continue or request a rollback.
    for _ in range(70):
        rows=inventory()
        if rows[i]["cid"] and not rows[i]["ready"] and all(live(row) for j,row in enumerate(rows) if j!=i):
            try:
                checks=[view(j) for j in range(3) if j!=i]
                if all(x["Writable"] and x["Members"]==2 and x["Peers"][SLOTS[i]]["Refusal"]==reason
                       for x in checks) and checks[0]["Ring"]==checks[1]["Ring"]:
                    break
            except sp.CalledProcessError:
                pass
        time.sleep(.5)
    else:
        raise roll.Stop("no healthy majority during exclusion")
    for _ in range(3):
        target=inventory()[i]
        need(target["cid"]==rows[i]["cid"] and target["restarts"]==0 and not target["ready"],
             "excluded process restarted or ready")
        kube("exec",PODS[i],"--","wget","-qO-","http://127.0.0.1:6061/live")
        time.sleep(1)
    if reason!="legacy":
        node=view(i)
        need(not node["Writable"] and not any(p["Wire"] for p in node["Peers"].values()),"rejected peer joined")
        stats=kube("exec",PODS[i],"--","wget","-qO-","http://127.0.0.1:6061/metrics")
        metric='tinode_cluster_handshake_rejections_total{reason="'+reason+'"}'
        need(any(x.startswith(metric) and float(x.split()[-1])>0 for x in stats.splitlines()),"no rejection metric")
    emit("excluded",slot=i,reason=reason,live=True,ready=False,restarts=0,survivors=checks)
    if reason!="window":
        import os
        sp.run(["node","tests/roll-matrix.mjs","kind",reason,"1","2","0"],check=True,
               env={**os.environ,"EVIDENCE":str(lab.STATE/"matrix.jsonl")})


def replace_fault(i, row, spec):
    need(i==(1 if mode=="unready" else 0),"wrong injection step")
    if mode=="incompatible":
        wrong_image(i,"im-dev:recovery-"+roll.NEXT+"-bad",1)
    elif mode=="unready":
        kube("patch","statefulset",SLOTS[i],"--type=json","-p",json.dumps([
             dict(op="replace",path="/spec/template/spec/containers/0/readinessProbe/httpGet/path",value="/no-ready")]))
        real_replace(i,inventory()[i],spec)
    else:
        raise ValueError("unknown fault")


def manual_swap(target,tag,floor,reason):
    before=inventory()
    spec=[(view(j)["Release"]["Build"],r["floor"]) for j,r in enumerate(before)]
    need(roll.healthy(before,spec),"initial cluster unhealthy")
    wrong_image(target,tag,floor)
    excluded(target,reason)
    prior=inventory()
    roll.replace(target,prior[target],spec[target])
    roll.observe(target,prior,spec,version=schema())
    emit("recovered",slot=target)


def partial_graph(topic):
    # Deliberately bypass release sequencing to test two overlapping
    # windows. The middle peer can reach both ends, the ends cannot link.
    import re
    need(re.fullmatch(r"grp[A-Za-z0-9_-]+",topic),"invalid topic")
    spec=[("im-"+roll.NEXT,1)]*3
    need(schema()==120 and roll.healthy(inventory(),spec),"expected all protocol 2 at floor 1")

    def change(i,target,wait=True,regroup=False):
        before=inventory()
        spec[i]=target
        roll.replace(i,before[i],target)
        if regroup:
            # The old minority may still be fenced until the compatible
            # replacement is running. Keep the original identities for observe.
            deadline=time.monotonic()+roll.WAIT
            while time.monotonic()<deadline:
                lab.room()
                rows=inventory()
                need(all(r["cid"]==before[j]["cid"] and r["uid"]==before[j]["uid"]
                         for j,r in enumerate(rows) if j!=i),"peer changed during regroup")
                if rows[i]["uid"]!=before[i]["uid"] and all(map(live,rows)) and roll.healthy(rows,spec):
                    emit("regrouped",slot=i)
                    break
                time.sleep(.4)
            else:
                raise roll.Stop("regroup timeout")
        if wait:
            roll.observe(i,before,spec)

    change(0,("im-"+lab.BRIDGE,1))
    change(2,("im-"+roll.NEXT,2),False)
    deadline=time.monotonic()+40
    seen=0
    expected=[1,0,1,2,0,2]
    while time.monotonic()<deadline and seen<22:
        try:
            views=[view(i,topic) for i in range(3)]
        except sp.CalledProcessError:
            time.sleep(.25)
            continue
        edges=[v["Peers"][s] for i,v in enumerate(views) for j,s in enumerate(SLOTS) if i!=j]
        wires=[p["Wire"] for p in edges]
        if wires!=expected or not all(edges[i]["Refusal"]=="window" for i in (1,4)):
            time.sleep(.25)
            continue
        writable=[v["Writable"] for v in views]
        owners=[v["Owner"] for v in views]
        claims=sum(w and o==s for w,o,s in zip(writable,owners,SLOTS))
        rings=[v["Ring"] for v in views]
        members=[v["Members"] for v in views]
        outcome="three" if members==[3]*3 and len(set(rings))==1 else "transition"
        for i in (0,2):
            if not writable[i] and rings[i]!=rings[1]==rings[2-i] and members[1]==members[2-i]==2:
                outcome=f"excluded-{i}"
        emit("partial",wires=wires,owners=owners,writable=writable,
             rings=rings,members=members,claims=claims,outcome=outcome)
        need(claims<=1,"overlapping owners")
        seen+=1
        time.sleep(.25)
    if seen:
        emit("partial-result",outcome=outcome,samples=seen)
    change(2,("im-"+roll.NEXT,1),regroup=True)
    change(0,("im-"+roll.NEXT,1))
    need(seen==22,"partial graph did not form")


if mode=="prepare-incompatible":
    tag,stamp=lab.build("incompatible")
    need(stamp=="im-"+roll.NEXT+"-bad","unexpected fault image")
    lab.load(tag)
    emit("test-image",build=stamp)
elif mode=="partial":
    partial_graph(sys.argv[2])
elif mode in ("legacy","window"):
    legacy=mode=="legacy"
    need(schema()==(119 if legacy else 120),"wrong schema for exclusion")
    manual_swap(0,"im-dev:recovery-"+(lab.LEGACY if legacy else lab.BRIDGE),1,
                "legacy" if legacy else "window")
elif mode=="excluded":
    excluded(0,"minimum")
elif mode=="unready-repair":
    # Undo the test-only probe fault. OnDelete keeps the faulty Pod in place.
    need(roll.journal()["phase"]=="install" and roll.journal()["step"]==1,"unexpected journal")
    need(not inventory()[1]["ready"],"fault not active")
    kube("patch","statefulset",SLOTS[1],"--type=json","-p",json.dumps([
        dict(op="replace",path="/spec/template/spec/containers/0/readinessProbe/httpGet/path",value="/ready")]))
    emit("probe-restored")
elif mode in ("unready","incompatible"):
    real_replace=roll.replace
    roll.replace=replace_fault
    try:
        roll.main(["resume" if mode=="unready" else "up","--step"])
    except roll.Stop as exc:
        expected="recovery timeout" if mode=="unready" else "unexpected template or image"
        need(str(exc)==expected and roll.journal()["phase"]=="install","unexpected stop")
        emit("auto-stop",reason=str(exc))
    else:
        raise roll.Stop("fault failed to stop rollout")
else:
    raise ValueError("unknown experiment")
