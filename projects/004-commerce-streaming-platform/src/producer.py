import argparse,json,random,time,uuid
from datetime import datetime,timezone
from confluent_kafka import Producer
def main():
    p=argparse.ArgumentParser()
    p.add_argument("--bootstrap",default="localhost:9092")
    p.add_argument("--orders",type=int,default=10000)
    p.add_argument("--rate",type=float,default=100)
    a=p.parse_args()
    if a.rate<=0: raise ValueError("rate must be positive")
    producer=Producer({"bootstrap.servers":a.bootstrap,"enable.idempotence":True,"acks":"all","compression.type":"lz4"})
    errors=[]
    def delivery(err,msg):
        if err: errors.append(str(err))
    rng=random.Random(42)
    for i in range(a.orders):
        order=uuid.uuid4().hex
        amount=rng.randrange(100,500000)
        for version,kind in enumerate(("ORDER","PAYMENT","INVENTORY","SHIPMENT"),1):
            event=dict(event_id=f"{order}-{version}",order_id=order,kind=kind,version=version,event_time=datetime.now(timezone.utc).isoformat(),amount_cents=amount if kind in ("ORDER","PAYMENT") else 0,sku=f"SKU-{rng.randrange(1000)}")
            if kind=="ORDER": sku=event["sku"]
            event["sku"]=sku
            payload=json.dumps(event).encode()
            for _ in range(2 if i%101==0 else 1):
                while True:
                    try:
                        producer.produce("commerce.events",key=order.encode(),value=payload,on_delivery=delivery)
                        break
                    except BufferError: producer.poll(0.1)
            producer.poll(0)
        time.sleep(1/a.rate)
        if errors: raise RuntimeError(errors[0])
    if producer.flush(30) or errors: raise RuntimeError("Delivery incomplete: "+str(errors[:3]))
if __name__=="__main__": main()
