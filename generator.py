"""Deterministic synthetic service telemetry; no customer or production data."""
from datetime import timedelta,timezone
import random,hashlib
from schema import Event,Seed
SERVICES=["checkout","search","accounts","catalog"]
def events(config:Seed):
    rng=random.Random(config.seed)
    anchor=config.anchor.astimezone(timezone.utc)
    namespace=hashlib.sha256((str(config.seed)+"|"+anchor.isoformat()+"|"+config.scenario).encode()).hexdigest()[:14]
    result=[]
    for i in range(config.count):
        service=rng.choices(SERVICES,weights=[3,4,2,3])[0]
        # Monotonic normal event time plus explicit delayed events.
        at=anchor+timedelta(seconds=i*3)
        if i>20 and rng.random()<.08:at-=timedelta(seconds=rng.randint(160,300))
        incident=config.scenario=="incident" and service=="checkout"
        error=rng.random()<(.35 if incident else .025)
        latency=rng.lognormvariate(5.65 if incident else 4.55,.65)
        result.append(Event(event_id=f"demo-{namespace}-{i}",service=service,event_time=at,status=503 if error else 200,latency_ms=round(min(latency*(2 if error else 1),120000),3)))
    return result
