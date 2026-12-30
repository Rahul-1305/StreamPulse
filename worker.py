"""Optional standalone projection worker; disable embedded worker if desired."""
import argparse,json,time
import store
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--once",action="store_true");p.add_argument("--interval",type=float,default=.5);p.add_argument("--limit",type=int,default=1000)
    a=p.parse_args()
    if not .05<=a.interval<=60 or not 1<=a.limit<=5000:p.error("interval .05–60 and limit 1–5000 required")
    try:
        while True:
            result=store.project(a.limit)
            if result["processed"] or a.once:print(json.dumps(result),flush=True)
            if a.once:return
            time.sleep(a.interval)
    except KeyboardInterrupt:pass
if __name__=="__main__":main()
