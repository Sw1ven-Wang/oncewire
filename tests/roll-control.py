"""Check deployment gates without requiring an active cluster."""
import hashlib
import io
from contextlib import chdir
from pathlib import Path
import sys
import tarfile
import tempfile
sys.path.insert(0,str(Path("deploy/k8s")))
from roll import transition, validate_archive, Stop, allowed

def rejected(call):
    try:
        call()
    except Stop:
        return
    raise AssertionError("unsafe operation allowed")

assert transition("up",1,1)==(2,1)
assert transition("raise",2,1)==(2,2)
assert transition("lower",2,2)==(2,1)
assert transition("down",2,1)==(1,1)
for command,protocol,floor in [("up",2,1),("raise",1,1),("down",2,2),("lower",2,1)]:
    rejected(lambda:transition(command,protocol,floor))
rejected(lambda:allowed("im-not-tested"))
with tempfile.TemporaryDirectory() as d:
    path=Path(d)/"uploads.tar"
    with tarfile.open(path,"w") as archive:
        for key in ("expected","extra"):
            item=tarfile.TarInfo("./"+key)
            item.size=1
            archive.addfile(item,io.BytesIO(b"x"))
    validate_archive(path,{"expected":(1,hashlib.sha256(b"x").hexdigest())})
    for bad in ({"missing":(1,"")},{"expected":(2,"")},{"expected":(1,"wrong")}):
        rejected(lambda:validate_archive(path,bad))
    for name,link in (("../outside",False),("/absolute",False),("expected",True)):
        with tarfile.open(path,"w") as archive:
            item=tarfile.TarInfo(name)
            if link:
                item.type=tarfile.SYMTYPE
                item.linkname="/outside"
            archive.addfile(item)
        rejected(lambda:validate_archive(path,{}))
print("window transitions and snapshot checks passed")

# A restart between patch and delete leaves the old running floor in place.
# A restart after delete should observe the replacement, never delete twice.
from unittest.mock import patch, Mock
import roll
import lab

with tempfile.TemporaryDirectory() as directory, chdir(directory):
    lab.run("git","init","-q","-b","fixture")
    def revision(name):
        path=Path("chat/server")/name
        path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(name)
        lab.run("git","add",path)
        lab.run("git","commit","-qm","Add "+name)
        return lab.run("git","rev-parse","--short","HEAD")

    source=revision("cluster.go")
    revision("db/mysql/rollout_test.go")
    assert lab.release("next")==source
    for name in ("db/mysql/rollout.go","testdata/cluster.gob"):
        changed=revision(name)
        assert lab.release("all")==changed
print("only Go test files excluded from chat release history")

bridge, latest = "im-"+roll.lab.BRIDGE, "im-"+roll.NEXT
def member(stamp, floor, podfloor):
    return dict(template=roll.image(stamp),current=roll.image(stamp),floor=floor,
                podfloor=podfloor,cid=stamp,uid="pod",ready=True,deleting=False)
def installed(state,phase,step):
    state.update(phase=phase,step=step)

def interrupted(podfloor, expired=False, unavailable=False, rollback=False):
    state=dict(phase="install",step=0,source=latest,target=latest,oldfloor=1,newfloor=2,
               startedms=roll.now()-(1801*1000 if expired else 0))
    rows=[member(latest,2,podfloor),member(latest,1,1),member(latest,1,1)]
    journal=Mock(return_value=state,side_effect=Stop("db unavailable") if unavailable else None)
    observe,replace=Mock(),Mock()
    with patch.multiple(roll,journal=journal,notify=Mock(),inventory=lambda:rows,
                        digest=lambda v:v,actual_digest=lambda r:r["cid"],healthy=lambda *a:True,
                        observe=observe,replace=replace,set_profile=Mock(),record=installed):
        action=lambda:roll.advance(state,rollback,True)
        if (expired and not rollback) or unavailable:
            rejected(action)
            assert not observe.called and not replace.called
        else:
            action()
            assert state["phase"]==("reverted" if rollback else "observed")
            assert replace.called==(podfloor==1 or rollback)
            assert observe.call_args.args[0]==(0 if replace.called else None)
interrupted(1)
interrupted(2)
interrupted(1,expired=True)
interrupted(1,unavailable=True)
interrupted(2,expired=True,rollback=True)
print("pending step, timeout, offline database and reverse order checks passed")
