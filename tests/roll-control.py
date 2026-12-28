"""Check deployment gates without requiring an active cluster."""
import hashlib
import io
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
print("window transitions and snapshot checks passed")
