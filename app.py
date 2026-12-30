"""FastAPI stream control plane, embedded worker and real SSE snapshots."""
from contextlib import asynccontextmanager
from pathlib import Path
import asyncio,csv,hmac,io,json,logging,os
from fastapi import FastAPI,HTTPException,Request,Depends,Query
from fastapi.responses import FileResponse,Response,StreamingResponse
from schema import Batch,Event,Process,Seed
import generator,store
ROOT=Path(__file__).resolve().parent
log=logging.getLogger("streampulse")
def auto_enabled():return os.getenv("STREAM_AUTO_PROJECT","1")!="0"
async def projection_loop(stop):
    while not stop.is_set():
        try:await asyncio.to_thread(store.project,1000)
        except Exception:log.exception("Projection worker failed; retrying")
        try:await asyncio.wait_for(stop.wait(),timeout=.5)
        except TimeoutError:pass
@asynccontextmanager
async def lifespan(app):
    stop=asyncio.Event();task=asyncio.create_task(projection_loop(stop)) if auto_enabled() else None
    yield
    if task:
        stop.set();await task
app=FastAPI(title="StreamPulse",version="2.0.0",description="Durable event-time analytics, replayable checkpoint and optional Kafka bridge.",lifespan=lifespan)
def auth(request:Request):
    secret=os.getenv("STREAM_TOKEN","")
    if secret:
        value=request.headers.get("authorization","")
        if len(secret)<16 or not secret.isascii():raise HTTPException(503,"STREAM_TOKEN must be ASCII and >=16 characters")
        if not value.startswith("Bearer ") or not value[7:].isascii() or not hmac.compare_digest(value[7:],secret):raise HTTPException(401,"Bearer token required")
@app.middleware("http")
async def headers(request,call_next):
    response=await call_next(request)
    for k,v in {"X-Content-Type-Options":"nosniff","X-Frame-Options":"DENY","Cache-Control":"no-store","Referrer-Policy":"no-referrer"}.items():response.headers[k]=v
    if request.url.path not in {"/docs","/redoc"}:response.headers["Content-Security-Policy"]="default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; object-src 'none'; frame-ancestors 'none'"
    return response
@app.get("/",include_in_schema=False)
@app.get("/live",include_in_schema=False)
def home():return FileResponse(ROOT/"dashboard.html")
@app.get("/dashboard.css",include_in_schema=False)
def css():return FileResponse(ROOT/"dashboard.css",media_type="text/css")
@app.get("/dashboard.js",include_in_schema=False)
def js():return FileResponse(ROOT/"dashboard.js",media_type="application/javascript")
@app.get("/api/health")
def health():return {"status":"ok","version":"2.0.0","auto_projection":auto_enabled(),"token_required":bool(os.getenv("STREAM_TOKEN",""))}
@app.get("/api/schema",dependencies=[Depends(auth)])
def schema():return Event.model_json_schema()
@app.post("/api/events",dependencies=[Depends(auth)])
def ingest(body:Batch):
    try:return store.ingest(body.events)
    except store.Conflict as e:raise HTTPException(409,str(e))
@app.post("/api/demo",dependencies=[Depends(auth)])
def demo(body:Seed):
    try:return store.ingest(generator.events(body))
    except store.Conflict as e:raise HTTPException(409,str(e))
    except ValueError as e:raise HTTPException(400,str(e))
@app.post("/api/process",dependencies=[Depends(auth)])
def process(body:Process):return store.project(body.limit)
@app.post("/api/replay",dependencies=[Depends(auth)])
def replay():
    try:return store.replay()
    except store.Capacity as e:raise HTTPException(409,str(e))
@app.get("/api/metrics",dependencies=[Depends(auth)])
def metrics(minutes:int=Query(60,ge=1,le=120)):return store.metrics(minutes)
@app.get("/api/events",dependencies=[Depends(auth)])
def events(limit:int=Query(50,ge=1,le=200)):return {"events":store.list_events(limit)}
@app.get("/api/quarantine",dependencies=[Depends(auth)])
def quarantined(limit:int=Query(50,ge=1,le=200)):return {"records":store.list_quarantine(limit)}
@app.get("/api/live",dependencies=[Depends(auth)])
async def live(request:Request,minutes:int=Query(60,ge=1,le=120),frames:int=Query(60,ge=1,le=120)):
    async def stream():
        for i in range(frames):
            if await request.is_disconnected():break
            snapshot=await asyncio.to_thread(store.metrics,minutes)
            yield "event: metrics\ndata: "+json.dumps(snapshot,separators=(",",":"))+"\n\n"
            if i+1<frames:await asyncio.sleep(1)
    return StreamingResponse(stream(),media_type="text/event-stream",headers={"Cache-Control":"no-cache","X-Accel-Buffering":"no"})
@app.get("/api/export.csv",dependencies=[Depends(auth)])
def export():
    buf=io.StringIO(newline="");w=csv.writer(buf);w.writerow(["service","events","5xx","4xx","error_rate","average_ms","p95_upper_ms","late_events"])
    for r in store.metrics()["services"]:
        name=r["service"]
        if name.startswith(("=","+","-","@","\t","\r")):name="'"+name
        w.writerow([name,r["events"],r["errors"],r["client_errors"],r["error_rate"],r["avg_latency_ms"],r["p95_upper_ms"],r["late_events"]])
    return Response(buf.getvalue(),media_type="text/csv",headers={"Content-Disposition":"attachment; filename=streampulse-services.csv"})
