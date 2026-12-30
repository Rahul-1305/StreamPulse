"""Optional Kafka consumer: persist valid event or quarantine metadata before broker commit."""
import argparse,os,json
from pydantic import ValidationError
from schema import Event
import store
def persist_and_commit(consumer,msg):
    source=(msg.topic(),msg.partition(),msg.offset())
    raw=msg.value()
    try:
        if not isinstance(raw,bytes) or len(raw)>16000:raise ValueError("Missing or oversized message")
        event=Event.model_validate_json(raw)
        result=store.ingest([event],source)
    except (ValidationError,ValueError,store.Conflict) as exc:
        # No untrusted payload stored/logged; offset and digest permit triage.
        reason="event_id_conflict" if isinstance(exc,store.Conflict) else "invalid_schema_or_payload"
        result=store.quarantine(source,raw,reason)
    committed=consumer.commit(message=msg,asynchronous=False)
    if committed and any(p.error for p in committed):raise RuntimeError("Kafka offset commit failed")
    store.ack(source)
    return result
def main():
    from confluent_kafka import Consumer,KafkaException
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--broker",default=os.getenv("KAFKA_BOOTSTRAP_SERVERS","localhost:9092"))
    p.add_argument("--topic",default="telemetry");p.add_argument("--group",default="streampulse-v2");a=p.parse_args()
    consumer=Consumer({"bootstrap.servers":a.broker,"group.id":a.group,"auto.offset.reset":"earliest","enable.auto.commit":False,"enable.auto.offset.store":False})
    consumer.subscribe([a.topic])
    try:
        while True:
            msg=consumer.poll(1)
            if msg is None:continue
            if msg.error():raise KafkaException(msg.error())
            print(json.dumps(persist_and_commit(consumer,msg)),flush=True)
    except KeyboardInterrupt:pass
    finally:consumer.close()
if __name__=="__main__":main()
