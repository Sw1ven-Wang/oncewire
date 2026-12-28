"""Interrupt the 119 expansion after DDL and exercise real recovery binaries."""
import hashlib
import json
import os
from pathlib import Path
import subprocess as sp
import sys
import time

sys.path.insert(0,str(Path("deploy/k8s")))
import fault
import lab
from roll import expand_offline, backup, digest, emit, inventory, healthy, image, kube, migrate, need, schema, sql, start_migration, NEXT, DB, AUTH

lab.verify()
bridge="im-"+lab.BRIDGE
new="im-"+NEXT

def summary():
    rows={}
    for table,columns,order in (
      ("messages","id,topic,seqid,`from`,createdat,head,content,deletedat,notifyroute","id"),
      ("msgdedup","topic,userid,cmid,seqid","topic,userid,cmid"),
      ("fileuploads","id,size,etag,location,status","id"),
      ("chunkparts","uploadid,chunkidx,size,sha256","uploadid,chunkidx")):
        values=sql(f"SELECT SHA2(CAST(JSON_ARRAY({columns}) AS CHAR),256) FROM {table} ORDER BY {order}")
        rows[table]=[len(values.splitlines()),hashlib.sha256(values.encode()).hexdigest()]
    emit("rows",schema=schema(),**rows)
    return rows


def interrupt():
    need(schema()==119 and healthy(inventory(),[(bridge,1)]*3),"expected healthy bridge")
    initial=summary()
    backup()
    # Hold the version row so a fast server cannot pass the chosen boundary.
    # The nonlocking version read and CREATE TABLE can still complete.
    proc=sp.Popen([lab.KUBE,"--cache-dir",lab.STATE/"cache","--context","kind-"+lab.NAME,"-n",lab.NS,
                   *DB,AUTH+"mysql -n -N -B tinode"],env={**os.environ,"HOME":str(lab.STATE)},
                   stdin=sp.PIPE,stdout=sp.PIPE,text=True)
    try:
        proc.stdin.write("BEGIN; SELECT value FROM kvmeta WHERE `key`='version' FOR UPDATE;\n")
        proc.stdin.flush()
        need(proc.stdout.readline().strip()=="119","lock failed")
        start_migration(new)
        for _ in range(100):
            if sql("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='cluster_rollouts'")=="1":
                break
            time.sleep(.3)
        else:
            raise RuntimeError("missing DDL")
        pod=json.loads(kube("get","pod","-l","job-name=expand-120","-o","json"))["items"][0]
        identity=fault.guard(pod)
        lab.run("docker","exec",lab.NODE,"sh","-ec",r"""
            p=/proc/$1
            grep -Fq "$2" "$p/cgroup"
            grep -Fq "pod$3.slice" "$p/cgroup"
            test "$(tr '\000' ' ' < "$p/cmdline")" = "./init-db --config=/etc/tinode/local.conf --upgrade --no_init "
            kill -KILL "$1"
        ""","--",*identity)
        fault.check_exit(identity)
        # Wait for the abandoned server session to release its lock. A
        # blocked MySQL statement can outlive the killed client.
        proc.stdin.write("ROLLBACK;\n")
        proc.stdin.close()
        proc.wait(timeout=10)
        time.sleep(2)
    finally:
        if proc.poll() is None:
            proc.stdin.close()
            proc.wait(timeout=10)
    need(schema()==119 and initial==summary(),"version or business rows changed after interrupt")
    emit("interrupted",version=119,table=True)
    migrate(new)
    need(initial==summary(),"migration mutated business rows")
    for flag in ("--reset=false","--upgrade"):
        job="check-bridge-"+("init" if "reset" in flag else "upgrade")
        spec=(lab.HERE/"init.yaml").read_text().replace("__IMAGE__",image(bridge))
        spec=spec.replace("init-db}",job+"}").replace('"--data=sample/data.json", "--reset=false"', '"'+flag+'"')
        kube("create","-f","-",data=spec)
        kube("wait","--for=condition=complete","job/"+job,"--timeout=90s",timeout=100)
        need(schema()==120,"bridge changed 120")
        emit("bridge-no-op",flag=flag,version=120)


def data(action):
    sp.run(["node","tests/roll-data.mjs",action],check=True)


def legacy():
    need(schema()==120,"legacy exercise starts on 120")
    data("seed")
    before=summary()
    lab.backup()
    need(not kube("get","pod","-l","app=tinode","-o","name"),"writers active")
    sql("UPDATE kvmeta SET value='119' WHERE `key`='version' AND value='120'")
    lab.deploy("legacy")
    need(before==summary(),"old startup changed rows")
    data("legacy")
    after=summary()
    lab.backup()
    expand_offline()
    lab.deploy("next")
    need(after==summary(),"second expansion changed rows")
    data("verify")


def offline():
    need(schema()==119,"wrong initial schema")
    before=summary()
    for release in ("bridge","legacy","bridge"):
        lab.backup()
        lab.deploy(release)
        need(before==summary(),"offline transition changed data")
        sp.run(["node","tests/m6-upgrade-data.mjs","check"],env={**os.environ,"BASE":"http://127.0.0.1:6551"},check=True)
        emit("offline",build=lab.release(release))


{"summary":summary,"interrupt":interrupt,"legacy":legacy,"offline":offline}[sys.argv[1]]()
