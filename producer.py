"""Emit deterministic NDJSON locally, or send synthetic events to a configured Kafka broker."""
import argparse,os,time
from datetime import datetime,timezone
from schema import Seed
from generator import events
def produce(producer,topic,batch):
    errors=[]
    def delivered(err,msg):
        if err:errors.append(str(err))
    deadline=time.monotonic()+60
    for event in batch:
        while True:
            if time.monotonic()>deadline:raise RuntimeError("Producer queue deadline exceeded")
            try:producer.produce(topic,key=event.service.encode(),value=event.model_dump_json().encode(),callback=delivered);break
            except BufferError:producer.poll(.2)
        producer.poll(0)
    remaining=producer.flush(30)
    if errors or remaining:raise RuntimeError("Producer delivery failed or timed out")
    return len(batch)
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--seed",type=int,default=42);p.add_argument("--count",type=int,default=200);p.add_argument("--scenario",choices=["normal","incident"],default="normal")
    p.add_argument("--broker");p.add_argument("--topic",default="telemetry");a=p.parse_args()
    batch=events(Seed(seed=a.seed,count=a.count,scenario=a.scenario))
    if not a.broker:
        for e in batch:print(e.model_dump_json())
    else:
        from confluent_kafka import Producer
        producer=Producer({"bootstrap.servers":a.broker,"enable.idempotence":True,"acks":"all","message.timeout.ms":30000})
        print("Delivered",produce(producer,a.topic,batch),"synthetic events")
if __name__=="__main__":main()
