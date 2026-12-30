"""Isolated, reproducible local throughput and replay consistency benchmark."""
import argparse,json,platform,tempfile,time,sys
from pathlib import Path
from datetime import timedelta
from schema import Seed
import generator,store
def run(count=10000):
    old=store.DB
    with tempfile.TemporaryDirectory() as tmp:
        store.DB=Path(tmp)/"bench.sqlite3"
        try:
            batches=[];remaining=count;seed=0
            while remaining:
                n=min(500,remaining);batches.append(generator.events(Seed(seed=seed,count=n,anchor=Seed().anchor+timedelta(seconds=seed*1500),scenario="incident" if seed%5==0 else "normal")));remaining-=n;seed+=1
            t=time.perf_counter()
            for batch in batches:store.ingest(batch)
            ingest=time.perf_counter()-t
            t=time.perf_counter();processed=0
            while True:
                r=store.project(1000);processed+=r["processed"]
                if not r["pending"]:break
            projection=time.perf_counter()-t
            before=store.metrics()
            t=time.perf_counter()
            for batch in batches:store.ingest(batch)
            duplicate_time=time.perf_counter()-t
            t=time.perf_counter();r=store.replay();replay_time=time.perf_counter()-t
            after=store.metrics()
            equivalent=before["summary"]==after["summary"] and before["services"]==after["services"] and before["series"]==after["series"]
            ok=processed==count and after["total_events"]==count and after["projected_events"]==count and after["duplicates"]==count and equivalent
            return {"scope":"Single-process SQLite WAL local synthetic benchmark; excludes Kafka, network, model and production infrastructure",
             "python":platform.python_version(),"platform":platform.system()+" "+platform.machine(),"events":count,"batch_size":500,"project_batch":1000,
             "ingest_seconds":round(ingest,4),"ingest_events_per_second":round(count/ingest,1),
             "projection_seconds":round(projection,4),"projection_events_per_second":round(count/projection,1),
             "duplicate_seconds":round(duplicate_time,4),"duplicates_suppressed":after["duplicates"],
             "replay_seconds":round(replay_time,4),"replay_equivalent":equivalent,"late_events":after["late_events"],"pending":after["pending"],"passed":ok}
        finally:store.DB=old
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--count",type=int,default=10000);p.add_argument("--report",type=Path);a=p.parse_args()
    if not 1<=a.count<=50000:p.error("count must be 1–50000")
    result=run(a.count);s=json.dumps(result,indent=2)
    if a.report:a.report.write_text(s+"\n",encoding="utf8")
    print(s);return 0 if result["passed"] else 1
if __name__=="__main__":sys.exit(main())
