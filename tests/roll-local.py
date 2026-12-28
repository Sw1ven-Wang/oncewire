"""Run a six-cell matrix in a uniquely named, disposable Compose project."""
import json
import os
from pathlib import Path
import secrets
import subprocess as sp
import sys
import tempfile
import time
import urllib.request

sys.path.insert(0, str(Path("deploy/k8s")))
import lab

root = "im-dev-roll-" + secrets.token_hex(4)
env = dict(os.environ, PROJECT=root, HTTP_PORT="6570", PORT0="6571", PORT1="6572", PORT2="6573")
out = Path(os.getenv("EVIDENCE", ".run/k8s/local.jsonl")).resolve()
env.update(EVIDENCE=str(out))
names = ["tinode-" + str(i) for i in range(3)]
base = ["docker", "compose", "-p", root, "-f", "deploy/compose.cluster.yml"]
started = time.time()
images = {key: lab.build(mode)[0] for key, mode in
          (("L","legacy"),("N","bridge"),("U","next"),("X","incompatible"))}
env["IMAGE"] = images["N"]
memory = {}

def record(**data):
    with out.open("a") as f:
        print(json.dumps(dict(at=round(time.time()*1000),**data),separators=(",",":")),file=f)

def dc(*args):
    try:
        return sp.check_output([*base,*args],env=env,stderr=sp.STDOUT,text=True,timeout=130).strip()
    except (sp.CalledProcessError,sp.TimeoutExpired) as error:
        output=error.output or ""
        print(output.decode(errors="replace") if isinstance(output,bytes) else output,file=sys.stderr)
        raise

def sample():
    for name in names+["db"]:
        value = lab.run("docker","exec",root+"-"+name+"-1","cat","/sys/fs/cgroup/memory.peak")
        memory[name]=max(memory.get(name,0),int(value))

def read(i,path):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{6574+i}/"+path,timeout=.65) as res:
            return res.read().decode() or "ok"
    except OSError:
        return None

def configure(layout,expected="111",floors="111",bench=False):
    services={}
    for i,key in enumerate(layout):
        services[names[i]]={"image":images[key],"ports":[f"127.0.0.1:{6574+i}:6061"],
                            "environment":{"ONCEWIRE_ROLLING_FLOOR":floors[i] if floors else "",
                                           "ONCEWIRE_PROBES":"1"}}
    overlay.write_text(json.dumps({"services":services}))
    dc("up","-d","--no-deps","--force-recreate",*names)
    deadline = time.monotonic()+40
    while time.monotonic()<deadline:
        mask="".join("1" if read(i,"ready") else "0" for i in range(3))
        if mask==expected and all(read(i,"live") for i in range(3)):
            nodes=[json.loads(read(i,"cluster") or "{}") for i in range(3)]
            wanted=expected.count("1")-1
            if all(key=="L" or (node["Writable"]==(expected[i]=="1") and
                   (expected[i]=="0" or node["Members"]==wanted+1) and
                   sum(p["Stable"] for p in node["Peers"].values())==(wanted if expected[i]=="1" else 0))
                   for i,(key,node) in enumerate(zip(layout,nodes))):
                break
        time.sleep(.3)
    else:
        raise RuntimeError("lease or readiness mismatch: "+layout+" "+mask)
    if layout.count("L")>=2:
        time.sleep(4)  # Legacy nodes do not export ring status.
    builds=[lab.run("curl","-sf","http://127.0.0.1:"+str(6571+i)+"/build-id.txt") for i in range(3)]
    assert all("im-"+images[k].split("recovery-")[-1]==v for k,v in zip(layout,builds))
    record(layout=layout,builds=builds,ready=mask,links=nodes)
    print(layout,mask,flush=True)

def run(layout,row,isolated=False):
    configure(layout,"011" if isolated else "111")
    args=["1","2","0"] if isolated else ["0","1"]
    sp.run(["node","tests/roll-matrix.mjs","local",row,*args],check=True,env=env)
    sample()

def migrate():
    dc("stop",*names)
    env["IMAGE"]=images["U"]
    dc("run","--rm","--no-deps","-T","init","--upgrade")

def benchmark(reverse):
    # Use the same committed data and principals on both sides. The old
    # process requires the marker 119. Move it only with all writers down.
    migrate()
    builds=(("L",119),("U",120))
    if reverse:
        builds=builds[::-1]
    for round in range(1,5):
        for key,version in builds:
            dc("stop",*names)
            dc("exec","-T","db","sh","-ec",
               'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql tinode -e \'UPDATE kvmeta SET value="'+
               str(version)+'" WHERE `key`="version"\'')
            configure(key*3,floors="")
            sp.run(["node","bench/rolling.mjs",images[key],str(round)],env=env,check=True)
            sample()

def matrix():
    run("LNN","legacy-bridge",True)
    run("NLL","bridge-legacy",True)
    run("NNN","bridge-bridge")
    migrate()
    run("NUU","bridge-next")
    run("UNN","next-bridge")
    run("UUU","next-next")
    run("XNN","incompatible",True)

# Bind mounts must be readable by the non-root image even after a 077 checkout.
for path in Path("deploy").glob("*.conf"):
    path.chmod(path.stat().st_mode | 0o444)

with tempfile.TemporaryDirectory(dir=lab.STATE) as tmp:
    overlay=Path(tmp)/"local.json"
    overlay.write_text('{"services":{}}')
    base.extend(["-f",str(overlay)])
    record(started=started,images=images,command=sys.argv)
    try:
        dc("up","-d","--wait","db")
        dc("run","--rm","--no-deps","-T","init","--reset=false")
        if sys.argv[1:] in (["bench"],["bench-reverse"]):
            cfg=json.loads(Path("deploy/tinode-cluster.conf").read_text())
            cfg["limits"]["user_msg_rate"]=0
            path=Path(tmp)/"rate.conf"
            path.write_text(json.dumps(cfg))
            path.chmod(0o644)
            env["CONF"]=str(path)
            benchmark(sys.argv[1]=="bench-reverse")
        else:
            matrix()
    finally:
        record(bytesPeak=memory,end=time.time())
        dc("down","-v","--remove-orphans")
