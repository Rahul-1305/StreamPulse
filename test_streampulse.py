import concurrent.futures,json,os,tempfile,time,unittest
from datetime import datetime,timezone,timedelta
from pathlib import Path
from unittest.mock import Mock,patch
from fastapi.testclient import TestClient
from pydantic import ValidationError
import app,store,generator,kafka_bridge,producer,benchmark
from schema import Event,Seed,Batch
BASE=datetime(2026,1,1,12,tzinfo=timezone.utc)
def event(id="one",at=BASE,status=200,latency=70,service="search"):
    return Event(event_id=id,event_time=at,status=status,latency_ms=latency,service=service)
class StoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.old=store.DB;store.DB=Path(self.tmp.name)/"test.sqlite3"
    def tearDown(self):store.DB=self.old;self.tmp.cleanup()
    def test_empty_metrics(self):
        s=store.metrics();self.assertEqual(s["total_events"],0);self.assertEqual(s["summary"]["events"],0);self.assertIsNone(s["watermark"])
    def test_seed_deterministic(self):
        a=generator.events(Seed(seed=42,count=100));b=generator.events(Seed(seed=42,count=100));self.assertEqual(a,b)
    def test_seed_prefix(self):
        self.assertEqual(generator.events(Seed(count=10)),generator.events(Seed(count=100))[:10])
    def test_seed_distinct_scenario(self):
        self.assertNotEqual(generator.events(Seed(count=1))[0].event_id,generator.events(Seed(count=1,scenario="incident"))[0].event_id)
    def test_insert_and_duplicate(self):
        e=event();self.assertEqual(store.ingest([e]),{"inserted":1,"duplicates":0})
        self.assertEqual(store.ingest([e]),{"inserted":0,"duplicates":1});self.assertEqual(store.metrics()["total_events"],1)
    def test_duplicate_with_same_instant(self):
        e=event();store.ingest([e])
        changed=e.model_copy(update={"event_time":BASE.astimezone(timezone(timedelta(hours=5,minutes=30)))})
        self.assertEqual(store.ingest([changed])["duplicates"],1)
    def test_conflicting_id_rollback(self):
        store.ingest([event()])
        with self.assertRaises(store.Conflict):store.ingest([event("fresh"),event(status=500)])
        self.assertEqual(store.metrics()["total_events"],1)
    def test_in_batch_conflicting_id_rollback(self):
        with self.assertRaises(store.Conflict):store.ingest([event(),event(status=500)])
        self.assertEqual(store.metrics()["total_events"],0)
    def test_in_batch_identical_duplicate(self):
        self.assertEqual(store.ingest([event(),event()]),{"inserted":1,"duplicates":1})
    def test_checkpoint_batches(self):
        store.ingest([event(str(i)) for i in range(10)])
        a=store.project(4);self.assertEqual(a["processed"],4);self.assertEqual(a["pending"],6)
        b=store.project(10);self.assertEqual(b["processed"],6);self.assertEqual(b["checkpoint"],10)
        self.assertEqual(store.project()["processed"],0)
    def test_projection_rollback(self):
        store.ingest([event("a"),event("b",service="checkout")])
        original=store.merge_window;calls=0
        def fail_second(*args):
            nonlocal calls;calls+=1
            if calls==2:raise OSError("simulated interruption")
            return original(*args)
        with patch("store.merge_window",side_effect=fail_second):
            with self.assertRaises(OSError):store.project()
        self.assertEqual(store.metrics()["checkpoint"],0);self.assertEqual(store.metrics()["summary"]["events"],0)
        self.assertEqual(store.project()["processed"],2)
    def test_event_time_late_correction(self):
        store.ingest([event("recent",BASE+timedelta(minutes=5)),event("late",BASE)])
        store.project();s=store.metrics(minutes=10)
        self.assertEqual(s["late_events"],1);self.assertEqual(sum(x["events"] for x in s["series"]),2)
        self.assertEqual(s["watermark"],"2026-01-01T12:03:00+00:00")
    def test_watermark_late_boundary(self):
        store.ingest([event("recent",BASE+timedelta(minutes=2)),event("boundary",BASE)])
        store.project();self.assertEqual(store.metrics()["late_events"],0)
    def test_zero_filled_minutes(self):
        store.ingest([event("a",BASE),event("b",BASE+timedelta(minutes=3))]);store.project()
        self.assertEqual([r["events"] for r in store.metrics(4)["series"]],[1,0,0,1])
    def test_error_classes(self):
        store.ingest([event("a",status=503),event("b",status=404),event("c",status=200)]);store.project()
        s=store.metrics()["summary"];self.assertEqual(s["errors"],1);self.assertEqual(s["client_errors"],1);self.assertAlmostEqual(s["error_rate"],1/3)
    def test_p95_histogram(self):
        self.assertEqual(store.p95([19,0,0,0,0,0,0,0,0,1]),25)
        self.assertEqual(store.p95([18,0,0,0,0,0,0,0,0,2]),120000)
        self.assertIsNone(store.p95([0]*len(store.BINS)))
    def test_latency_average(self):
        store.ingest([event("a",latency=20),event("b",latency=80)]);store.project()
        self.assertEqual(store.metrics()["summary"]["avg_latency_ms"],50)
        self.assertEqual(store.metrics()["summary"]["p95_upper_ms"],100)
    def test_alert_threshold(self):
        store.ingest([event(str(i),status=503 if i==1 else 200) for i in range(10)]);store.project()
        self.assertEqual(len(store.metrics()["alerts"]),1)
    def test_alert_small_sample(self):
        store.ingest([event("fail",status=503)]);store.project();self.assertEqual(store.metrics()["alerts"],[])
    def test_replay_equivalence(self):
        store.ingest(generator.events(Seed(count=300,scenario="incident")));store.project(100);store.project(500)
        before=store.metrics();r=store.replay();after=store.metrics()
        for key in ["summary","services","series","late_events","alerts"]:self.assertEqual(before[key],after[key])
        self.assertEqual(r["processed"],300);self.assertEqual(after["generation"],1)
    def test_replay_failure_preserves_old_projection(self):
        store.ingest([event()]);store.project();before=store.metrics()
        with patch("store.merge_window",side_effect=OSError("fail")):
            with self.assertRaises(OSError):store.replay()
        after=store.metrics();self.assertEqual(before["summary"],after["summary"]);self.assertEqual(before["generation"],after["generation"])
    def test_replay_limit(self):
        store.ingest([event()])
        with patch("store.REPLAY_LIMIT",0):
            with self.assertRaises(store.Capacity):store.replay()
    def test_concurrent_project(self):
        store.ingest([event(str(i)) for i in range(60)])
        with concurrent.futures.ThreadPoolExecutor(3) as pool:
            rs=list(pool.map(lambda _:store.project(20),range(3)))
        self.assertEqual(sum(r["processed"] for r in rs),60);self.assertEqual(store.metrics()["summary"]["events"],60)
    def test_concurrent_ingest(self):
        e=event()
        with concurrent.futures.ThreadPoolExecutor(4) as pool:rs=list(pool.map(lambda _:store.ingest([e]),range(4)))
        self.assertEqual(sum(r["inserted"] for r in rs),1);self.assertEqual(store.metrics()["duplicates"],3)
    def test_bad_status(self):
        with self.assertRaises(ValidationError):event(status=600)
    def test_bad_latency(self):
        with self.assertRaises(ValidationError):event(latency=float("nan"))
        with self.assertRaises(ValidationError):event(latency=-1)
        with self.assertRaises(ValidationError):event(latency=True)
    def test_timezone_required(self):
        with self.assertRaises(ValidationError):Event(event_id="x",service="search",event_time="2026-01-01T00:00:00",status=200,latency_ms=1)
    def test_microsecond_conflict(self):
        store.ingest([event()])
        with self.assertRaises(store.Conflict):store.ingest([event(at=BASE+timedelta(microseconds=1))])
    def test_schema_version(self):
        with self.assertRaises(ValidationError):Event(event_id="x",service="search",event_time=BASE,status=200,latency_ms=1,schema_version=2)
    def test_event_feed_order(self):
        store.ingest([event("a"),event("b")]);self.assertEqual([r["event_id"] for r in store.list_events()],["b","a"])
    def test_kafka_commit_after_durable_write(self):
        msg=Mock();msg.topic.return_value="telemetry";msg.partition.return_value=0;msg.offset.return_value=7;msg.value.return_value=event().model_dump_json().encode()
        consumer=Mock()
        def commit(**kwargs):
            m=store.metrics();self.assertEqual(m["total_events"],1);self.assertEqual(m["broker_offsets"][0]["durable_offset"],7);self.assertFalse(kwargs["asynchronous"]);return []
        consumer.commit.side_effect=commit
        self.assertEqual(kafka_bridge.persist_and_commit(consumer,msg)["inserted"],1)
        self.assertEqual(kafka_bridge.persist_and_commit(consumer,msg)["duplicates"],1)
        self.assertEqual(store.metrics()["broker_offsets"][0]["acked_offset"],7)
    def test_kafka_invalid_quarantine_then_commit(self):
        msg=Mock();msg.topic.return_value="telemetry";msg.partition.return_value=1;msg.offset.return_value=8;msg.value.return_value=b"not-json"
        consumer=Mock()
        def commit(**kwargs):self.assertEqual(store.metrics()["quarantined"],1);return []
        consumer.commit.side_effect=commit
        self.assertTrue(kafka_bridge.persist_and_commit(consumer,msg)["quarantined"])
        self.assertFalse(kafka_bridge.persist_and_commit(consumer,msg)["quarantined"])
        self.assertEqual(store.metrics()["total_events"],0)
        self.assertNotIn("not-json",json.dumps(store.list_quarantine()))
    def test_kafka_conflict_quarantine(self):
        store.ingest([event()]);msg=Mock();msg.topic.return_value="telemetry";msg.partition.return_value=0;msg.offset.return_value=1;msg.value.return_value=event(status=503).model_dump_json().encode()
        consumer=Mock();consumer.commit.return_value=[]
        self.assertEqual(kafka_bridge.persist_and_commit(consumer,msg)["reason"],"event_id_conflict")
        self.assertEqual(store.metrics()["total_events"],1)
    def test_kafka_db_failure_no_commit(self):
        m=Mock();m.topic.return_value="t";m.partition.return_value=0;m.offset.return_value=1;m.value.return_value=event().model_dump_json().encode()
        c=Mock()
        with patch("store.ingest",side_effect=OSError("disk unavailable")):
            with self.assertRaises(OSError):kafka_bridge.persist_and_commit(c,m)
        c.commit.assert_not_called()
    def test_kafka_broker_commit_failure(self):
        m=Mock();m.topic.return_value="t";m.partition.return_value=0;m.offset.return_value=1;m.value.return_value=event().model_dump_json().encode()
        c=Mock();p=Mock();p.error=True;c.commit.return_value=[p]
        with self.assertRaises(RuntimeError):kafka_bridge.persist_and_commit(c,m)
        self.assertEqual(store.metrics()["total_events"],1);self.assertIsNone(store.metrics()["broker_offsets"][0]["acked_offset"])
    def test_quarantine_conflict(self):
        store.quarantine(("t",0,1),b"a","invalid")
        with self.assertRaises(store.Conflict):store.quarantine(("t",0,1),b"b","invalid")
    def test_producer_mock(self):
        p=Mock();p.flush.return_value=0
        self.assertEqual(producer.produce(p,"telemetry",[event()]),1)
        self.assertEqual(json.loads(p.produce.call_args.kwargs["value"])["event_id"],"one")
    def test_producer_timeout(self):
        p=Mock();p.flush.return_value=1
        with self.assertRaises(RuntimeError):producer.produce(p,"telemetry",[event()])
    def test_small_benchmark(self):
        result=benchmark.run(100);self.assertTrue(result["passed"]);self.assertEqual(result["duplicates_suppressed"],100)
class ApiTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.old=store.DB;store.DB=Path(self.tmp.name)/"test.sqlite3"
        self.env=patch.dict(os.environ,{"STREAM_AUTO_PROJECT":"0","STREAM_TOKEN":""});self.env.start()
        self.so=TestClient(app.app);self.c=self.so.__enter__()
    def tearDown(self):
        self.so.__exit__(None,None,None);self.env.stop();store.DB=self.old;self.tmp.cleanup()
    def test_assets(self):
        for path in ["/","/live","/dashboard.css","/dashboard.js","/api/health","/api/schema"]:self.assertEqual(self.c.get(path).status_code,200)
    def test_security_headers(self):self.assertIn("default-src 'self'",self.c.get("/").headers["content-security-policy"])
    def test_ingest_process_replay(self):
        self.assertEqual(self.c.post("/api/demo",json={"count":50}).json()["inserted"],50)
        self.assertEqual(self.c.post("/api/process",json={"limit":10}).json()["pending"],40)
        self.assertEqual(self.c.post("/api/replay").json()["processed"],50)
        self.assertEqual(self.c.get("/api/metrics").json()["projected_events"],50)
    def test_api_conflict(self):
        e=event().model_dump(mode="json");self.c.post("/api/events",json={"events":[e]})
        self.assertEqual(self.c.post("/api/events",json={"events":[{**e,"status":500}]}).status_code,409)
    def test_api_bad_request(self):self.assertEqual(self.c.post("/api/events",json={"events":[]}).status_code,422)
    def test_sse_frame(self):
        response=self.c.get("/api/live?frames=1")
        self.assertEqual(response.status_code,200);self.assertIn("text/event-stream",response.headers["content-type"])
        line=next(x for x in response.text.splitlines() if x.startswith("data: "));self.assertEqual(json.loads(line[6:])["total_events"],0)
    def test_export(self):
        store.ingest([event(service="-search")]);store.project();r=self.c.get("/api/export.csv")
        self.assertIn("'-search",r.text);self.assertIn("text/csv",r.headers["content-type"])
    def test_token_auth(self):
        with patch.dict(os.environ,{"STREAM_TOKEN":"a"*32}):
            self.assertEqual(self.c.get("/api/metrics").status_code,401)
            self.assertEqual(self.c.get("/api/metrics",headers={"Authorization":"Bearer "+"a"*32}).status_code,200)
    def test_invalid_token_config(self):
        with patch.dict(os.environ,{"STREAM_TOKEN":"short"}):self.assertEqual(self.c.get("/api/events").status_code,503)
    def test_auto_worker(self):
        with patch.dict(os.environ,{"STREAM_AUTO_PROJECT":"1"}):
            with TestClient(app.app) as client:
                client.post("/api/demo",json={"count":15})
                for _ in range(40):
                    if client.get("/api/metrics").json()["projected_events"]==15:break
                    time.sleep(.05)
                else:self.fail("embedded worker did not project")
if __name__=="__main__":unittest.main()
