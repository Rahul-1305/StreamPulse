"""Start real Uvicorn, ingest duplicate-safe traffic, verify auto projection, SSE and replay."""
import json,os,socket,subprocess,sys,tempfile,time,urllib.request
from pathlib import Path
def main():
    with tempfile.TemporaryDirectory() as tmp:
        with socket.socket() as s:s.bind(("127.0.0.1",0));port=s.getsockname()[1]
        base=f"http://127.0.0.1:{port}"
        with open(Path(tmp)/"server.log","w+") as log:
            server=subprocess.Popen([sys.executable,"-m","uvicorn","app:app","--host","127.0.0.1","--port",str(port)],env={**os.environ,"STREAM_DB":str(Path(tmp)/"test.db"),"STREAM_AUTO_PROJECT":"1","STREAM_TOKEN":""},stdout=log,stderr=log)
            def read(path,data=None,as_json=True):
                req=urllib.request.Request(base+path,data=None if data is None else json.dumps(data).encode(),headers={"Content-Type":"application/json"})
                with urllib.request.urlopen(req,timeout=10) as r:return json.load(r) if as_json else r.read()
            try:
                for _ in range(60):
                    try:read("/api/health");break
                    except OSError:time.sleep(.2)
                else:raise RuntimeError("Server did not start")
                assert b"Stream overview" in read("/",as_json=False)
                assert read("/api/demo",{"count":100,"scenario":"incident"})["inserted"]==100
                assert read("/api/demo",{"count":100,"scenario":"incident"})["duplicates"]==100
                for _ in range(60):
                    a=read("/api/metrics")
                    if a["projected_events"]==100:break
                    time.sleep(.1)
                else:raise RuntimeError("Auto projection failed")
                assert b"event: metrics" in read("/api/live?frames=1",as_json=False)
                assert read("/api/replay",{})["processed"]==100
                b=read("/api/metrics");assert b["summary"]==a["summary"] and b["duplicates"]==100
                assert b"service,events" in read("/api/export.csv",as_json=False)
                print("PASS: live HTTP dashboard, idempotent ingestion, embedded worker, real SSE, replay and CSV export.")
            finally:
                server.terminate()
                try:server.wait(10)
                except subprocess.TimeoutExpired:server.kill();server.wait()
if __name__=="__main__":main()
