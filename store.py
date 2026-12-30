"""Single-node durable event log, atomic projections and Kafka quarantine metadata."""
from contextlib import contextmanager
from pathlib import Path
from datetime import datetime,timezone,timedelta
from collections import defaultdict
import bisect,hashlib,json,math,os,sqlite3,time
DB=Path(os.getenv("STREAM_DB","local_data/streampulse.sqlite3"))
BUCKET_MS=60_000
LATE_MS=120_000
BINS=[25,50,100,200,400,800,1600,3200,6400,120000]
REPLAY_LIMIT=200_000
class Conflict(Exception):pass
class Capacity(Exception):pass
def epoch_us(dt):
    return (dt-datetime(1970,1,1,tzinfo=timezone.utc))//timedelta(microseconds=1)
def now_us():return time.time_ns()//1000
def iso(ms):
    return datetime.fromtimestamp(ms/1000,tz=timezone.utc).isoformat() if ms is not None else None
@contextmanager
def connect():
    DB.parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(DB,timeout=20,isolation_level=None)
    db.row_factory=sqlite3.Row
    db.execute("PRAGMA busy_timeout=20000")
    db.execute("PRAGMA journal_mode=WAL");db.execute("PRAGMA synchronous=FULL")
    db.executescript("""
    CREATE TABLE IF NOT EXISTS events(seq INTEGER PRIMARY KEY,event_id TEXT UNIQUE NOT NULL,
      service TEXT NOT NULL,event_us INTEGER NOT NULL,status INTEGER NOT NULL,latency REAL NOT NULL,
      ingested_us INTEGER NOT NULL,schema_version INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS windows(bucket_ms INTEGER NOT NULL,service TEXT NOT NULL,
      count INTEGER NOT NULL,errors INTEGER NOT NULL,client_errors INTEGER NOT NULL,
      late INTEGER NOT NULL,total_latency REAL NOT NULL,hist TEXT NOT NULL,
      PRIMARY KEY(bucket_ms,service));
    CREATE TABLE IF NOT EXISTS checkpoint(id INTEGER PRIMARY KEY CHECK(id=1),seq INTEGER NOT NULL,
      max_event_ms INTEGER,late INTEGER NOT NULL,generation INTEGER NOT NULL,updated_us INTEGER);
    INSERT OR IGNORE INTO checkpoint VALUES(1,0,NULL,0,0,NULL);
    CREATE TABLE IF NOT EXISTS counters(id INTEGER PRIMARY KEY CHECK(id=1),duplicates INTEGER NOT NULL);
    INSERT OR IGNORE INTO counters VALUES(1,0);
    CREATE TABLE IF NOT EXISTS quarantine(topic TEXT NOT NULL,partition_id INTEGER NOT NULL,offset_id INTEGER NOT NULL,
      payload_sha256 TEXT NOT NULL,size_bytes INTEGER NOT NULL,reason TEXT NOT NULL,created_us INTEGER NOT NULL,
      PRIMARY KEY(topic,partition_id,offset_id));
    CREATE TABLE IF NOT EXISTS broker_offsets(topic TEXT NOT NULL,partition_id INTEGER NOT NULL,
      durable_offset INTEGER NOT NULL,acked_offset INTEGER,updated_us INTEGER NOT NULL,PRIMARY KEY(topic,partition_id));
    """)
    try:yield db
    finally:db.close()
@contextmanager
def tx(db,write=True):
    db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
    try:yield;db.execute("COMMIT")
    except BaseException:db.execute("ROLLBACK");raise
def _broker_seen(db,source):
    if source:
        db.execute("""INSERT INTO broker_offsets VALUES(?,?,?,NULL,?) ON CONFLICT(topic,partition_id)
        DO UPDATE SET durable_offset=MAX(durable_offset,excluded.durable_offset),updated_us=excluded.updated_us""",(*source,now_us()))
def ingest(events,source=None):
    inserted=duplicates=0
    with connect() as db,tx(db):
        for e in events:
            params=(e.event_id,e.service,epoch_us(e.event_time),e.status,e.latency_ms,e.schema_version)
            existing=db.execute("SELECT event_id,service,event_us,status,latency,schema_version FROM events WHERE event_id=?",(e.event_id,)).fetchone()
            if existing:
                if tuple(existing)!=params:raise Conflict("Conflicting duplicate event_id: "+e.event_id)
                duplicates+=1
            else:
                db.execute("INSERT INTO events(event_id,service,event_us,status,latency,schema_version,ingested_us) VALUES(?,?,?,?,?,?,?)",(*params,now_us()))
                inserted+=1
        db.execute("UPDATE counters SET duplicates=duplicates+? WHERE id=1",(duplicates,))
        _broker_seen(db,source)
    return {"inserted":inserted,"duplicates":duplicates}
def quarantine(source,payload,reason):
    raw=payload if isinstance(payload,bytes) else b""
    digest=hashlib.sha256(raw).hexdigest()
    with connect() as db,tx(db):
        prior=db.execute("SELECT payload_sha256 FROM quarantine WHERE topic=? AND partition_id=? AND offset_id=?",source).fetchone()
        if prior and prior["payload_sha256"]!=digest:raise Conflict("Quarantine source offset reused with different payload")
        if not prior:db.execute("INSERT INTO quarantine VALUES(?,?,?,?,?,?,?)",(*source,digest,len(raw),reason,now_us()))
        _broker_seen(db,source)
    return {"quarantined":not bool(prior),"reason":reason}
def ack(source):
    topic,partition,offset=source
    with connect() as db,tx(db):
        db.execute("UPDATE broker_offsets SET acked_offset=MAX(COALESCE(acked_offset,-1),?),updated_us=? WHERE topic=? AND partition_id=? AND durable_offset>=?",(offset,now_us(),topic,partition,offset))
def empty():
    return {"count":0,"errors":0,"client_errors":0,"late":0,"total_latency":0.0,"hist":[0]*len(BINS)}
def merge_window(db,bucket,service,group):
    old=db.execute("SELECT * FROM windows WHERE bucket_ms=? AND service=?",(bucket,service)).fetchone()
    if old:
        for key in ("count","errors","client_errors","late","total_latency"):group[key]+=old[key]
        group["hist"]=[a+b for a,b in zip(group["hist"],json.loads(old["hist"]))]
    db.execute("INSERT OR REPLACE INTO windows VALUES(?,?,?,?,?,?,?,?)",
        (bucket,service,group["count"],group["errors"],group["client_errors"],group["late"],group["total_latency"],json.dumps(group["hist"],separators=(",",":"))))
def _step(db,cp,limit):
    rows=db.execute("SELECT * FROM events WHERE seq>? ORDER BY seq LIMIT ?",(cp["seq"],limit)).fetchall()
    if not rows:return 0
    groups=defaultdict(empty);max_event=cp["max_event_ms"];late=cp["late"]
    for r in rows:
        ms=r["event_us"]//1000
        is_late=max_event is not None and ms<max_event-LATE_MS
        max_event=ms if max_event is None else max(max_event,ms)
        late+=int(is_late)
        g=groups[(ms//BUCKET_MS*BUCKET_MS,r["service"])]
        g["count"]+=1;g["errors"]+=int(r["status"]>=500);g["client_errors"]+=int(400<=r["status"]<500)
        g["late"]+=int(is_late);g["total_latency"]+=r["latency"]
        g["hist"][bisect.bisect_left(BINS,r["latency"])]+=1
    for (bucket,service),group in groups.items():merge_window(db,bucket,service,group)
    seq=rows[-1]["seq"] if rows else cp["seq"]
    updated=now_us() if rows else cp["updated_us"]
    db.execute("UPDATE checkpoint SET seq=?,max_event_ms=?,late=?,updated_us=? WHERE id=1",(seq,max_event,late,updated))
    return len(rows)
def project(limit=500):
    with connect() as db,tx(db):
        cp=dict(db.execute("SELECT * FROM checkpoint").fetchone())
        n=_step(db,cp,limit)
        cp=dict(db.execute("SELECT * FROM checkpoint").fetchone())
        pending=db.execute("SELECT COUNT(*) FROM events WHERE seq>?",(cp["seq"],)).fetchone()[0]
        return {"processed":n,"checkpoint":cp["seq"],"pending":pending,"generation":cp["generation"]}
def replay():
    """Rebuild in one write transaction; readers see old or complete new projection."""
    with connect() as db,tx(db):
        n=db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        if n>REPLAY_LIMIT:raise Capacity("Replay exceeds local 200,000-event limit")
        db.execute("DELETE FROM windows")
        db.execute("UPDATE checkpoint SET seq=0,max_event_ms=NULL,late=0,generation=generation+1,updated_us=NULL WHERE id=1")
        processed=0
        while True:
            cp=dict(db.execute("SELECT * FROM checkpoint").fetchone())
            step=_step(db,cp,2000);processed+=step
            if not step:break
        cp=dict(db.execute("SELECT * FROM checkpoint").fetchone())
        return {"processed":processed,"checkpoint":cp["seq"],"pending":0,"generation":cp["generation"]}
def p95(hist):
    total=sum(hist)
    if not total:return None
    target=math.ceil(total*.95);running=0
    for high,n in zip(BINS,hist):
        running+=n
        if running>=target:return high
def accumulate(g,r):
    for key in ("count","errors","client_errors","late","total_latency"):g[key]+=r[key]
    g["hist"]=[a+b for a,b in zip(g["hist"],json.loads(r["hist"]) if isinstance(r["hist"],str) else r["hist"])]
def summarize(g):
    count=g["count"]
    return {"events":count,"errors":g["errors"],"client_errors":g["client_errors"],"late_events":g["late"],"error_rate":g["errors"]/count if count else 0,
            "avg_latency_ms":round(g["total_latency"]/count,2) if count else None,"p95_upper_ms":p95(g["hist"])}
def metrics(minutes=60):
    with connect() as db,tx(db,False):
        cp=dict(db.execute("SELECT * FROM checkpoint").fetchone())
        total=db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        pending=db.execute("SELECT COUNT(*) FROM events WHERE seq>?",(cp["seq"],)).fetchone()[0]
        duplicates=db.execute("SELECT duplicates FROM counters").fetchone()[0]
        services=defaultdict(empty);all_group=empty()
        for r in db.execute("SELECT * FROM windows"):
            accumulate(services[r["service"]],r);accumulate(all_group,r)
        last=cp["max_event_ms"]//BUCKET_MS*BUCKET_MS if cp["max_event_ms"] is not None else None
        recent=defaultdict(empty);alerts=[]
        if last is not None:
            first=last-(minutes-1)*BUCKET_MS
            for r in db.execute("SELECT * FROM windows WHERE bucket_ms>=? AND bucket_ms<=? ORDER BY bucket_ms,service",(first,last)):
                accumulate(recent[r["bucket_ms"]],r)
                if r["count"]>=5 and r["errors"]/r["count"]>=.10:
                    alerts.append({"bucket":iso(r["bucket_ms"]),"service":r["service"],"events":r["count"],"errors":r["errors"],"error_rate":r["errors"]/r["count"]})
            series=[{"bucket":iso(bucket),**summarize(recent[bucket])} for bucket in range(first,last+1,BUCKET_MS)]
        else:series=[]
        offsets=[dict(r) for r in db.execute("SELECT * FROM broker_offsets ORDER BY topic,partition_id LIMIT 100")]
        rejected=db.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0]
    return {"total_events":total,"projected_events":total-pending,"pending":pending,"duplicates":duplicates,
      "checkpoint":cp["seq"],"generation":cp["generation"],"max_event_time":iso(cp["max_event_ms"]),
      "watermark":iso(cp["max_event_ms"]-LATE_MS) if cp["max_event_ms"] is not None else None,
      "late_events":cp["late"],"quarantined":rejected,"summary":summarize(all_group),
      "services":[{"service":s,**summarize(g)} for s,g in sorted(services.items())],"series":series,
      "alerts":alerts[-30:][::-1],"broker_offsets":offsets,"window_minutes":minutes,
      "projection_updated":iso(cp["updated_us"]//1000) if cp["updated_us"] else None}
def list_events(limit=50):
    with connect() as db:return [{"seq":r["seq"],"event_id":r["event_id"],"service":r["service"],"event_time":iso(r["event_us"]//1000),"status":r["status"],"latency_ms":r["latency"]} for r in db.execute("SELECT * FROM events ORDER BY seq DESC LIMIT ?",(limit,))]
def list_quarantine(limit=50):
    with connect() as db:return [dict(r) for r in db.execute("SELECT * FROM quarantine ORDER BY created_us DESC LIMIT ?",(limit,))]
