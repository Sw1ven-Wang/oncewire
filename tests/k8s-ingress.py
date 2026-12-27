"""Exercise the lab gateway's real retry policy against three controlled upstreams."""
import http.client
import pathlib
import subprocess
import tempfile
import time

nginx = pathlib.Path("deploy/k8s/nginx.conf").read_text()
for i in range(3):
    nginx = nginx.replace(f"edge-{i}:6060", f"127.0.0.1:{6553+i}")
nginx = nginx.replace("http {", """http {
    server {listen 127.0.0.1:6553; return 503;}
    server {listen 127.0.0.1:6554; return 200;}
    server {listen 127.0.0.1:6555; return 200;}""")
with tempfile.TemporaryDirectory(prefix="im-dev-gateway-") as tmp:
    conf = pathlib.Path(tmp, "nginx.conf")
    conf.write_text(nginx)
    cid = subprocess.check_output(["docker", "run", "-d", "--rm", "--name", "im-dev-gateway-test",
                                  "--publish", "127.0.0.1:6552:8080", "-v", f"{conf}:/etc/nginx/nginx.conf:ro",
                                  "nginx:1.28-alpine"], text=True).strip()
    try:
        for _ in range(50):
            try:
                c = http.client.HTTPConnection("127.0.0.1", 6552, timeout=1)
                c.request("GET", "/")
                if c.getresponse().status == 200:
                    c.close()
                    break
            except OSError:
                time.sleep(.1)
        for method, path in [("POST", "/v0/file/u/"), ("PUT", "/v0/file/chunked/test/0"),
                             ("POST", "/v0/file/chunked/test/complete"), ("DELETE", "/v0/file/chunked/test"),
                             ("POST", "/v0/channels/lp"), ("GET", "/v0/channels"), ("GET", "/build-id.txt")]:
            c = http.client.HTTPConnection("127.0.0.1", 6552, timeout=3)
            headers = {"Cookie": "im_start=0"}
            if path == "/v0/channels":
                headers.update(Upgrade="websocket", Connection="Upgrade")
            c.request(method, path, headers=headers)
            r = c.getresponse()
            route = r.getheader("X-Im-Backend", "").split(", ")
            print(method, path, r.status, route)
            assert route[0].endswith(":6553")
            assert (r.status, len(route)) == ((200, 2) if method == "GET" else (503, 1))
            c.close()
    finally:
        subprocess.run(["docker", "stop", cid], check=True, stdout=subprocess.DEVNULL)
