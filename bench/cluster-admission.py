"""Overlay a benchmark without changing the archived server builds."""
import json
from pathlib import Path
import subprocess
import tempfile

root=Path(__file__).resolve().parents[1]
source=root/"bench/cluster-admission_test.go"
with tempfile.TemporaryDirectory() as folder:
    overlay=Path(folder)/"bench.json"
    overlay.write_text(json.dumps({"Replace":{str(root/"chat/server/admission_bench_test.go"):str(source)}}))
    subprocess.run(["go","-C","chat","test","-tags","mysql","-overlay",str(overlay),"-run","^$",
                    "-bench","^BenchmarkClusterBody$","-benchtime=400ms","-count=8","-cpu=1","./server"],
                   cwd=root,check=True)
