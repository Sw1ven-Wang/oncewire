"""Verify the actual rendered resources without a Kubernetes dependency."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path("deploy/k8s")))
import lab

docs=[]
lab.kube=lambda *a,**kw: docs.append(kw["data"])
lab.apply("chat","im-dev:sample")
assert len(docs)==3
for i,doc in enumerate(docs):
    assert f"name: tinode-{i}" in doc and "replicas: 1" in doc
    assert "type: OnDelete" in doc and "image: im-dev:sample" in doc
    assert f"slot: tinode-{i}" in doc and "__" not in doc
    assert f"tinode-{i}-0" in Path("deploy/k8s/gateway.yaml").read_text()
print("independently pinned OnDelete templates",len(docs))
