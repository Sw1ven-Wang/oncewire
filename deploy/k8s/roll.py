"""One controlled change at a time in the checkout-owned kind cluster."""
import fcntl
import hashlib
import json
import os
import secrets
import shutil
import subprocess as sp
import sys
import tarfile
import time
from pathlib import Path

import lab
from lab import STATE, SLOTS, NS, KUBE, NODE

# Only revise this list after testing the corresponding artifacts.
NEXT = "7a51e37"
BUILDS = {f"im-{v}{extra}": p for p, v in ((1, lab.BRIDGE), (2, NEXT))
          for extra in ("", "-fault")}
PODS = tuple(s + "-0" for s in SLOTS)
COLUMNS = "runid,phase,step,source,target,oldfloor,newfloor,startedms"
DB = ["exec", "-i", "db-0", "--", "sh", "-ec"]
AUTH = 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" '
WAIT, WATCH, LIMIT = 90, 10, 1800


class Stop(Exception):
    pass


def need(ok, why):
    if not ok:
        raise Stop(why)


def now():
    return round(time.time()*1000)


def emit(event, **fields):
    print(json.dumps(dict(at=now(), event=event, **fields), separators=(",", ":")), flush=True)


def kube(*args, **kw):
    return lab.kube(*args, timeout=kw.pop("timeout", 12), **kw)


def sql(query):
    return kube(*DB, AUTH+"mysql --binary-mode -N -B tinode", data=query, stderr=sp.DEVNULL)


def schema():
    value = sql("SELECT value, COALESCE((SELECT value FROM kvmeta WHERE `key`='min_adapter'),'-') "
                "FROM kvmeta WHERE `key`='version'")
    need(value in ("119\t-", "119\t119", "120\t119"), "unsupported schema or missing compatibility floor")
    return int(value[:3])


def allowed(stamp):
    need(stamp in BUILDS, "unverified build")
    return BUILDS[stamp]


def image(stamp):
    allowed(stamp)
    return "im-dev:recovery-"+stamp[3:]


def transition(command, protocol, floor):
    target = {("up",1,1):(2,1), ("down",2,1):(1,1),
              ("raise",2,1):(2,2), ("lower",2,2):(2,1)}.get((command,protocol,floor))
    need(target, "invalid transition for current protocol and floor")
    return target


def digest(stamp):
    # Check the actual config digest in the runtime, not just the local tag.
    tag = image(stamp)
    expected = lab.run("docker","image","inspect",tag,"-f","{{.Id}}")
    need(f"{tag} {expected}" in lab.IMAGES.read_text().splitlines(), "image not built by this lab")
    # Docker stores the multi-platform index, ctr imports one platform and
    # CRI reports its config digest. Compare like with like at each layer.
    manifest=lab.run("docker","image","inspect","--platform=linux/amd64",tag,"-f","{{.Id}}")
    ctr=("docker","exec",NODE,"ctr","-n","k8s.io")
    full="docker.io/library/"+tag
    entries=lab.run(*ctr,"images","ls").splitlines()
    need(any(line.split()[0]==full and line.split()[2]==manifest for line in entries if line.strip()),
         "unexpected platform manifest")
    expected_config=json.loads(lab.run(*ctr,"content","get",manifest))["config"]["digest"]
    current=json.loads(lab.run("docker","exec",NODE,"crictl","inspecti",full))["status"]["id"]
    need(current==expected_config,"unexpected runtime image digest")
    return current


def prepare():
    mode, _ = (STATE/"profile").read_text().split()
    for target in (("bridge-all","all") if mode in ("all","bridge-all") else ("bridge","next")):
        lab.room()
        tag, stamp = lab.build(target)
        need(image(stamp)==tag, "release catalog changed")
        lab.load(tag)
        emit("image", build=stamp, digest=digest(stamp))


def validate_archive(path, refs):
    pending = dict(refs)
    with tarfile.open(path) as tar:
        for entry in tar:
            name = entry.name.removeprefix("./")
            need(".." not in Path(name).parts and not name.startswith("/") and
                 (entry.isfile() or entry.isdir()), "unsafe upload archive")
            if name in refs:
                need(name in pending and entry.isfile(), "duplicate upload")
                size, expected = pending.pop(name)
                need(entry.size==size, "wrong upload size")
                if expected:
                    with tar.extractfile(entry) as stream:
                        need(hashlib.file_digest(stream,"sha256").hexdigest()==expected, "wrong upload digest")
    need(not pending, "missing upload in snapshot")


def references(dump):
    # Recover the exact snapshot's file index, including active chunk parts.
    # Read just the single-row inserts emitted by our own mysqldump. Replay
    # into temporary tables scoped to this one mysql session.
    tables = ("fileuploads","chunkuploads","chunkparts")
    statements = [f"CREATE TEMPORARY TABLE snap_{t} LIKE {t};" for t in tables]
    with dump.open() as f:
        for line in f:
            for t in tables:
                prefix = f"INSERT INTO `{t}` VALUES "
                if line.startswith(prefix):
                    statements.append(f"INSERT INTO snap_{t} VALUES "+line[len(prefix):])
    statements.append("""
SELECT f.location,f.size,IFNULL(c.sha256,'-') FROM snap_fileuploads f
LEFT JOIN snap_chunkuploads c ON c.fileid=f.id AND c.state='completed' WHERE f.status=1;
SELECT CONCAT('/data/uploads/.chunked/',p.uploadid,'/chunk.',p.chunkidx,'.',p.sha256),p.size,p.sha256
FROM snap_chunkparts p JOIN snap_chunkuploads c ON c.id=p.uploadid
WHERE c.state IN ('uploading','merging');""")
    result = {}
    for line in sql("\n".join(statements)).splitlines():
        name, size, sha = line.split("\t")
        need(name.startswith("/data/uploads/"), "unexpected upload location")
        result[name[len("/data/uploads/"):]] = (int(size), "" if sha=="-" else sha)
    return result


def backup():
    version = schema()
    for attempt in range(1,4):
        dest = STATE/("online-"+str(time.time_ns()))
        dest.mkdir(mode=0o700)
        try:
            (dest/"version").write_text(str(version)+"\n")
            for file,command in (("tinode.sql",[*DB, AUTH+"mysqldump --single-transaction "
                                    "--hex-blob --skip-extended-insert --databases tinode"]),
                                 ("uploads.tar",["exec",PODS[0],"--","tar","-cf","-","-C","/data/uploads","."])):
                with (dest/file).open("wb") as f:
                    sp.run([KUBE,"--cache-dir",STATE/"cache","--context","kind-"+lab.NAME,"-n",NS,*command],
                           env={**os.environ,"HOME":str(STATE)}, stdin=sp.DEVNULL, stdout=f, stderr=sp.DEVNULL,
                           check=True,timeout=90)
            need("Dump completed" in lab.run("tail","-1",dest/"tinode.sql"),"incomplete SQL snapshot")
            refs = references(dest/"tinode.sql")
            validate_archive(dest/"uploads.tar",refs)
            need(schema()==version,"schema changed during backup")
            hashes=lab.run("sha256sum","version","tinode.sql","uploads.tar",cwd=dest)
            (dest/"SHA256SUMS").write_text(hashes+"\n")
            lab.run("sha256sum","-c","SHA256SUMS",cwd=dest)
            emit("snapshot",path=dest.name,files=len(refs),version=version,attempt=attempt)
            return dest
        except (Stop,sp.SubprocessError,tarfile.TarError,UnicodeError) as error:
            shutil.rmtree(dest)
            emit("retry-snapshot",attempt=attempt,reason=type(error).__name__)
            if attempt==3:
                raise


def start_migration(stamp):
    need(allowed(stamp)==2,"wrong migration image")
    digest(stamp)
    need(schema()==119,"migration requires schema 119")
    name = "job/expand-120"
    previous = kube("get",name,"--ignore-not-found","-o","json")
    if previous:
        status = json.loads(previous)["status"]
        need(not status.get("active"),"another migration is still active")
        kube("delete",name,timeout=60)
    spec = (lab.HERE/"init.yaml").read_text().replace("__IMAGE__",image(stamp))
    spec = spec.replace("init-db}", "expand-120}").replace("backoffLimit: 1","backoffLimit: 0")
    spec = spec.replace('"--data=sample/data.json", "--reset=false"', '"--upgrade", "--no_init"')
    kube("create","-f","-",data=spec)
    emit("migration-start")
    return name


def migrate(stamp):
    name=start_migration(stamp)
    kube("wait","--for=condition=complete",name,"--timeout=95s",timeout=100)
    need(schema()==120, "migration did not publish schema 120")
    emit("migration-complete")


def expand_offline():
    # Stop and back up explicitly before entering this path. A live cluster
    # can only expand via the gated bridge rollout.
    need(not kube("get","pod","-l","app in (tinode,gateway)","-o","name") and
         not kube("get","pod/notify","--ignore-not-found","-o","name"),"stop writers with lab.sh backup first")
    need(schema()==119, "expected schema 119")
    mode,_=(STATE/"profile").read_text().split()
    target="im-"+NEXT+("-fault" if mode in ("all","bridge-all") else "")
    digest(target)
    snapshots=sorted(STATE.glob("snapshot-*/SHA256SUMS"))
    need(snapshots and (snapshots[-1].parent/"version").read_text().strip()=="119","missing offline snapshot")
    lab.run("sha256sum","-c","SHA256SUMS",cwd=snapshots[-1].parent)
    migrate(target)


def inventory():
    names = ["statefulset/"+s for s in SLOTS] + ["pod/"+s for s in PODS]
    items = json.loads(kube("get", *names, "--ignore-not-found", "-o", "json"))["items"]
    objects = {item["metadata"]["name"]: item for item in items}
    result = []
    for slot,pod in zip(SLOTS,PODS):
        sts = objects[slot]["spec"]
        need(sts["replicas"]==1 and sts["updateStrategy"]["type"]=="OnDelete","layout changed")
        template = sts["template"]["spec"]["containers"][0]
        obj = objects.get(pod,{})
        meta = obj.get("metadata",{})
        status = (obj.get("status",{}).get("containerStatuses") or [{}])[0]
        flags = {item["name"]:item.get("value") for item in template["env"]}
        need(flags["POD_NAME"]==slot and template["env"][1]["name"]=="ONCEWIRE_ROLLING_FLOOR",
             "logical identity or rolling environment changed")
        running=(obj.get("spec",{}).get("containers") or [{}])[0]
        env={item["name"]:item.get("value") for item in running.get("env",[])}
        need(not obj or env.get("POD_NAME")==slot,"running identity changed")
        result.append(dict(uid=meta.get("uid"), deleting=bool(meta.get("deletionTimestamp")),
            ready=bool(status.get("ready")), restarts=status.get("restartCount"),
            current=running.get("image"),podfloor=int(env.get("ONCEWIRE_ROLLING_FLOOR") or 0),
            template=template["image"],floor=int(flags.get("ONCEWIRE_ROLLING_FLOOR") or 0),
            cid=status.get("containerID"),rv=objects[slot]["metadata"]["resourceVersion"]))
    return result


def view(i, topic=""):
    return json.loads(kube("exec",PODS[i],"--","wget","-T","2","-qO-",
                      "http://127.0.0.1:6061/cluster"+("?topic="+topic if topic else ""),
                      stderr=sp.DEVNULL))


def live(row):
    return row["uid"] and row["cid"] and row["ready"] and not row["deleting"]


def actual_digest(row):
    # A Pod status imageID can refer to a manifest rather than a config.
    cid = row["cid"].removeprefix("containerd://")
    obj = json.loads(lab.run("docker","exec",NODE,"crictl","inspect",cid))
    need(obj["status"]["labels"]["io.kubernetes.pod.uid"] == row["uid"],"wrong container")
    return obj["status"]["imageId"]


def matches(row, spec):
    stamp,floor = spec
    return row["current"]==row["template"]==image(stamp) and row["podfloor"]==row["floor"]==floor


def healthy(rows, specs, skip=None):
    reports = {}
    for i,(row,spec) in enumerate(zip(rows,specs)):
        if i==skip:
            continue
        need(matches(row,spec), "unexpected template or image")
        if not live(row):
            return False
        try:
            node = view(i)
        except sp.CalledProcessError:
            return False
        need(node["Node"]==SLOTS[i] and node["Release"]==dict(
            Protocol=allowed(spec[0]),Minimum=1,Floor=spec[1],Build=spec[0]), "unexpected running release")
        if not node["Writable"] or (skip is None and node["Members"]!=3):
            return False
        reports[i]=node
    if len({v["Ring"] for v in reports.values()})!=1:
        return False
    for i,local in reports.items():
        for j,remote in reports.items():
            if i==j:
                continue
            peer=local["Peers"][SLOTS[j]]
            wire=min(local["Release"]["Protocol"],remote["Release"]["Protocol"])
            if not peer["Stable"] or peer["Refusal"] or peer["Release"]!=remote["Release"] or peer["Wire"]!=wire:
                return False
            if wire==2:
                need(peer.get("Schema")==120,"peer did not report its startup schema")
    return True


def journal():
    if schema()==119:
        return None
    values=sql(f"SELECT {COLUMNS} FROM cluster_rollouts ORDER BY id DESC LIMIT 1")
    if not values:
        return None
    row=dict(zip(COLUMNS.split(","),values.split("\t"),strict=True))
    for key in ("step","oldfloor","newfloor","startedms"):
        row[key]=int(row[key])
    allowed(row["source"])
    allowed(row["target"])
    need(0<=row["step"]<=3 and len(row["runid"])==32 and all(
        c in "0123456789abcdef" for c in row["runid"]), "invalid rollout state")
    return row


def record(state,phase,step):
    state.update(phase=phase,step=step)
    fields=",".join("'"+str(state[k])+"'" for k in COLUMNS.split(","))
    sql(f"BEGIN; INSERT INTO cluster_rollouts({COLUMNS}) VALUES({fields}); "
        "DELETE FROM cluster_rollouts WHERE id <= (SELECT cutoff FROM (SELECT id cutoff "
        "FROM cluster_rollouts ORDER BY id DESC LIMIT 1 OFFSET 256) x); COMMIT;")
    need(journal()==state,"journal changed")
    emit(phase, step=step, source=state["source"],target=state["target"],
         floors=[state["oldfloor"],state["newfloor"]])


def replace(i, row, spec):
    target, floor = spec
    # Test the resource version and UID separately. A deletion racing this
    # update cannot cause a second replacement of the newly created Pod.
    patch=[dict(op="test",path="/metadata/resourceVersion",value=row["rv"]),
           dict(op="replace",path="/spec/template/spec/containers/0/image",value=image(target)),
           dict(op="replace",path="/spec/template/spec/containers/0/env/1/value",value=str(floor))]
    kube("patch","statefulset",SLOTS[i],"--type=json","-p",json.dumps(patch))
    updated=inventory()[i]
    need(updated["floor"]==floor and updated["template"]==image(target), "template patch did not take effect")
    if updated["uid"]==row["uid"] and not updated["deleting"] and row["uid"]:
        delete(i,row["uid"])


def delete(i,uid):
    options=dict(apiVersion="v1",kind="DeleteOptions",preconditions=dict(uid=uid))
    kube("delete","--raw",f"/api/v1/namespaces/{NS}/pods/{PODS[i]}","-f","-",
         data=json.dumps(options))


def observe(i,before,specs,version=120):
    deadline=time.monotonic()+WAIT
    stable=None
    identities=None
    while time.monotonic()<deadline:
        lab.room()
        rows=inventory()
        for k,row in enumerate(rows):
            if k!=i:
                need(live(row) and row["cid"]==before[k]["cid"] and row["uid"]==before[k]["uid"],
                     "another member restarted or left readiness")
        if i is not None:
            member=rows[i]
            if not member["uid"] or member["uid"]==before[i]["uid"] or member["deleting"]:
                time.sleep(.4)
                continue
            need(member["restarts"] in (None,0), "replacement restarted")
        current=[r["cid"] for r in rows]
        if identities:
            need(current==identities,"replacement changed during observation")
        ok=healthy(rows,specs)
        if ok and stable is None:
            if i is not None:
                need(actual_digest(rows[i])==digest(specs[i][0]),"unexpected replacement image")
            identities=current
            stable=time.monotonic()
            emit("stable",slot=i,watch=WATCH)
        if stable is not None:
            need(ok,"lost health during observation")
            if time.monotonic()-stable>=WATCH:
                need(schema()==version,"schema changed")
                return
        time.sleep(.5)
    raise Stop("recovery timeout")


def notify(stamp, verify_only=False):
    if not stamp.endswith("-fault"):
        return
    pod=json.loads(kube("get","pod/notify","-o","json"))
    if pod["spec"]["containers"][0]["image"]!=image(stamp):
        need(not verify_only,"unexpected notification worker")
        kube("set","image","pod/notify","notify="+image(stamp))
    for _ in range(50):
        current=json.loads(kube("get","pod/notify","-o","json"))
        s=(current["status"].get("containerStatuses") or [{}])[0]
        if s.get("ready") and s["image"].split("/")[-1]==image(stamp):
            worker=dict(uid=current["metadata"]["uid"],cid=s["containerID"])
            need(actual_digest(worker)==digest(stamp),"unexpected notification image")
            emit("notify",build=stamp,preflight=verify_only)
            return
        time.sleep(.5)
    raise Stop("notify worker not ready")


def begin(command):
    prior=journal()
    need(not prior or prior["phase"] in ("done","reverted"),"rollout already open, use resume or rollback")
    rows=inventory()
    source=view(0)["Release"]["Build"]
    old=rows[0]["floor"]
    protocol,floor=transition(command,allowed(source),old)
    target=next(k for k,v in BUILDS.items() if v==protocol and k.endswith("-fault")==source.endswith("-fault"))
    for stamp in sorted({source,target}):
        digest(stamp)
    specs=[(source,old)]*3
    need(healthy(rows,specs),"expected three healthy members of one release")
    expected=digest(source)
    need(all(actual_digest(r)==expected for r in rows),"unexpected running image")
    need(schema()==120 or allowed(source)==1,"unexpected source schema")
    notify(source,verify_only=True)
    backup()
    if schema()==119:
        migrate(target)
    after=inventory()
    need([r["cid"] for r in rows]==[r["cid"] for r in after] and healthy(after,specs),"members changed during preflight")
    state=dict(runid=secrets.token_hex(16),source=source,target=target,
               oldfloor=old,newfloor=floor,startedms=now())
    record(state,"begin",0)
    return state


def set_profile(stamp):
    mode=("bridge-all" if allowed(stamp)==1 else "all") if stamp.endswith("-fault") else (
          "bridge" if allowed(stamp)==1 else "next")
    (STATE/"profile").write_text(mode+" "+stamp)


def advance(state,reverse=False,single=False):
    need(state is not None,"no rollout")
    phase=state["phase"]
    need(phase not in ("done","reverted"),"completed, start a new rollout")
    need(reverse or phase not in ("undo","restored"),"use rollback to finish reverting")
    old=(state["source"],state["oldfloor"])
    new=(state["target"],state["newfloor"])
    need(any((allowed(new[0]),new[1])==spec for spec in
             {(1,1):[(2,1)],(2,1):[(1,1),(2,2)],(2,2):[(2,1)]}.get((allowed(old[0]),old[1]),[])),
         "invalid journal transition")
    digests={stamp:digest(stamp) for stamp in {old[0],new[0]}}
    # Upgrade the consumer first and downgrade it last.
    destination=old if reverse else new
    if allowed(destination[0])==2:
        notify(destination[0])
    count=state["step"]+int(phase in ("install","undo") and reverse)
    while count!=(0 if reverse else 3):
        need(journal()==state,"journal changed or database unavailable")
        need(reverse or now()-state["startedms"]<=LIMIT*1000, "mixed window expired, use rollback")
        i=count-1 if reverse else count
        pending=state["phase"] in ("install","undo")
        specs=[new]*count+[old]*(3-count)
        before=inventory()
        need(healthy(before,specs,i if pending else None),"members unhealthy or changed")
        for j,r in enumerate(before):
            if (not pending or i!=j) or (matches(r,destination) and live(r)):
                expected=destination if pending and i==j else specs[j]
                need(actual_digest(r)==digests[expected[0]],"unexpected running image")
        specs[i]=destination
        record(state,"undo" if reverse else "install",i)
        if pending and matches(before[i],destination):
            # A previous process may have exited during observation. Never
            # delete the same healthy Pod a second time.
            observe(None,before,specs)
        else:
            replace(i,before[i],destination)
            observe(i,before,specs)
        count+=-1 if reverse else 1
        record(state,"restored" if reverse else "observed",count)
        if single and count not in (0,3):
            return
    if allowed(destination[0])==1:
        notify(destination[0])
    need(healthy(inventory(),[destination]*3),"final health check failed")
    set_profile(destination[0])
    record(state,"reverted" if reverse else "done",count)


def main(args):
    lab.verify()
    need(len(args)==1 or len(args)==2 and args[1]=="--step", "specify one action, optionally --step")
    cmd=args[0]
    if cmd=="status":
        emit("status",version=schema(),journal=journal(),members=inventory())
        return
    with (STATE/"roll.lock").open("w") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if cmd=="prepare":
            prepare()
        elif cmd=="backup":
            backup()
        elif cmd=="expand-offline":
            expand_offline()
        elif cmd in ("resume","rollback","up","down","raise","lower"):
            state=journal() if cmd in ("resume","rollback") else begin(cmd)
            advance(state,cmd=="rollback","--step" in args)
        else:
            raise Stop("use prepare, status, backup, expand-offline, up, down, raise, lower, resume or rollback")


if __name__=="__main__":
    try:
        main(sys.argv[1:])
    except (Stop,KeyError,ValueError,sp.SubprocessError,OSError) as exc:
        emit("stopped",reason=str(exc) if isinstance(exc,Stop) else type(exc).__name__)
        sys.exit(1)
