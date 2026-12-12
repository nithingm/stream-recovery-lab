"""Run only against a fresh, dedicated Compose project from this repository."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
from time import monotonic, sleep, time_ns
from urllib.request import urlopen
from urllib.error import URLError

from confluent_kafka import Producer
import psycopg

ROOT = Path(__file__).resolve().parent
FLINK = "http://127.0.0.1:18081"
N = 3000
GATE = 1501

def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)

def compose(*args):
    subprocess.run(["docker","compose",*args],cwd=ROOT,check=True,timeout=100)

def api(url):
    with urlopen(url,timeout=4) as response:
        return json.load(response)

def wait(label, check, timeout=100):
    start = monotonic()
    last = None
    while monotonic()-start < timeout:
        try:
            result = check()
            if result:
                return result
        except (URLError,TimeoutError,ConnectionError) as error:
            last = str(error)
        sleep(.25)
    raise RuntimeError(f"Timeout waiting for {label}: {last}")

def amount(i):
    return 100 + (i*7919)%49901

def verify(rows, totals, n=N):
    expected = [(i,amount(i)) for i in range(1,n+1)]
    require(rows==expected,"Ledger IDs or cents differ from producer manifest")
    require(totals==(n,sum(x[1] for x in expected)),"Aggregate drift")
    return hashlib.sha256(json.dumps(rows,separators=(",",":")).encode()).hexdigest()

def run(db):
    def one(sql):
        return db.execute(sql).fetchone()[0]
    def entries():
        return one("select entries from settlement")
    require(entries()==0,"Use an empty lab volume")
    wait("Flink worker",lambda: api(FLINK+"/overview")["slots-total"]>0)
    compose("exec","-T","broker","/opt/kafka/bin/kafka-topics.sh","--bootstrap-server","broker:9092",
            "--create","--topic","payments","--partitions","1","--replication-factor","1")
    compose("exec","-T","manager","flink","run","-d","-c","lab.RecoveryJob","/opt/lab/recovery.jar")
    jid=wait("job",lambda: next((j["id"] for j in api(FLINK+"/jobs")["jobs"] if j["status"]=="RUNNING"),None))
    def checkpoints():
        return api(FLINK+"/jobs/"+jid+"/checkpoints")["latest"]
    def completed():
        return (checkpoints().get("completed") or {}).get("id",0)
    def checkpoint_after_drain():
        # Skip the possibly in-flight barrier.
        before=completed()
        return wait("two fresh checkpoints",lambda: newer(before))
    def newer(before):
        value=completed()
        return value if value>=before+2 else None
    producer=Producer({"bootstrap.servers":"127.0.0.1:19092","enable.idempotence":True,
                       "message.timeout.ms":120000,"linger.ms":5,"log_level":0})
    errors=[]
    acknowledged=[]
    def callback(i, sent):
        def record(err,msg):
            if err:
                errors.append(str(err))
            else:
                acknowledged.append([msg.offset(),i,sent-epoch])
        return record
    def send(ids,flush=True):
        for i in ids:
            sent=time_ns()//1000000
            producer.produce("payments",key=str(i),value=f"{i},{amount(i)},{sent}",callback=callback(i,sent))
        if flush:
            drain()
    def drain():
        require(producer.flush(100)==0 and not errors,"Delivery error: "+str(errors[:1]))
    epoch=time_ns()//1000000
    start=monotonic()
    points=[]
    def mark(name):
        t=round(monotonic()-start,3)
        points.append(dict(name=name,t=t,posted=entries()))
        print(points[-1],flush=True)
        return t

    mark("Start")
    send([1])
    wait("first commit",lambda: entries()==1)
    t0=mark("Warm")
    send(range(2,GATE))
    wait("steady batch",lambda: entries()==GATE-1)
    t1=mark("Batch committed")
    cp=checkpoint_after_drain()
    mark("Checkpoint")
    db.execute("insert into fault_gate values (%s)",(GATE,))
    send([GATE])
    wait("commit before barrier",lambda: entries()==GATE)
    kill=mark("Worker kill")
    compose("kill","-s","SIGKILL","worker")
    send([1,*range(GATE+1,2201)])
    require(entries()==GATE,"Worker did not stop")
    mark("Worker restart")
    compose("start","worker")
    wait("first new post",lambda: entries()>GATE)
    resumed=mark("Posting resumed")
    wait("catch-up",lambda: entries()==2200)
    caught=mark("Backlog clear")
    restored=checkpoints().get("restored") or {}
    require(restored.get("id",0)>=cp,"No recent restored checkpoint")
    require(one(f"select count(*) from delivery where event_id={GATE} and not applied and not state_seen")>=1,
            "Expected a replay of the payment committed before the crash")
    require(one("select count(*) from delivery where event_id=1 and state_seen and not applied")>=1,
            "Restored keyed state did not recognize the old payment")
    checkpoint_after_drain()
    compose("stop","-t","10","broker")
    stop=mark("Broker offline")
    send(range(2201,N+1),flush=False)
    sleep(3)
    require(entries()==2200 and len(producer)>0,"Producer did not buffer the outage")
    restart=mark("Broker restart")
    compose("start","broker")
    drain()
    wait("broker recovery",lambda: entries()==N)
    clear=mark("Queue drained")
    # Exercise duplicates with IDs from before and after both faults.
    send(range(25,N+1,25))
    wait("intentional duplicates",lambda: one("select count(*) from delivery where state_seen and not applied")>=121)
    checkpoint_after_drain()
    rows=db.execute("select event_id,cents from ledger order by event_id").fetchall()
    totals=db.execute("select entries,total_cents from settlement").fetchone()
    digest=verify(rows,totals)
    require(one("select count(*) from delivery where applied")==N,"Duplicate effect detected")
    require(one("select count(distinct event_id) from delivery where state_seen and not applied and (event_id=1 or event_id%25=0)")==121,
            "Expected evidence for every intentional duplicate")
    # Check immutable identity in a rolled-back probe, separate from stream metrics.
    try:
        with db.transaction(force_rollback=True):
            db.execute("select post_payment(1,%s,0,true)",(amount(1)+1,))
    except psycopg.errors.RaiseException as error:
        require("Conflicting amount" in str(error),"Unexpected rejection")
    else:
        raise RuntimeError("Ledger accepted a different amount for an existing ID")
    stats=db.execute("""select count(*), count(*) filter(where not applied),
            count(*) filter(where not applied and not state_seen) from delivery""").fetchone()
    require(stats[1]==stats[0]-N and stats[2]>=1,"Replay reconciliation failed")
    ms=[float(x[0]) for x in db.execute("select extract(epoch from posted_at)*1000-sent_ms from ledger order by event_id")]
    def p95(samples):
        return round(sorted(samples)[(95*len(samples)+99)//100-1],2)
    def monitoring():
        found=api("http://127.0.0.1:19090/api/v1/query?query=lab_payments")["data"]["result"]
        return found and int(found[0]["value"][1])==N
    wait("Prometheus sample",monitoring,35)
    dash=wait("provisioned Grafana dashboard",lambda:api("http://127.0.0.1:13000/api/dashboards/uid/recovery"),35)
    require(len(dash["dashboard"]["panels"])==6,"Missing Grafana panels")
    mark("Verified")
    # Publish only the synthetic transaction fields. Times are milliseconds
    # from controller start on the same host. Kafka uses a single partition.
    receipts=db.execute("""select seq, d.event_id, cents,
            floor(extract(epoch from observed_at)*1000)::bigint-%s,
            state_seen, applied from delivery d join ledger l using(event_id) order by seq""",(epoch,)).fetchall()
    acknowledged.sort()
    require([r[0] for r in acknowledged]==list(range(N+121)),"Unexpected offsets")
    require([(r[1],r[2]) for r in receipts if r[5]]==rows,"Receipt data differs from ledger")
    require(len(receipts)==stats[0],"Incomplete delivery data")
    return dict(version=2,commit=os.getenv("GITHUB_SHA","local"),run=os.getenv("GITHUB_RUN_ID","local"),
        receipts=receipts,acknowledged=acknowledged,
        points=points,unique=N,sent=N+121,deliveries=stats[0],suppressed=stats[1],replays=stats[2],
        cents=totals[1],digest=digest,restored=restored["id"],steady_rate=round((GATE-2)/(t1-t0),1),
        steady_p95_ms=p95(ms[1:GATE-1]),overall_p95_ms=p95(ms),worker_resume_s=round(resumed-kill,3),
        worker_drain_s=round(caught-kill,3),broker_drain_s=round(clear-restart,3),broker_outage_s=round(clear-stop,3),
        prometheus_payments=N,grafana_panels=len(dash["dashboard"]["panels"]),conflict_rejected=True)

if __name__=="__main__":
    with psycopg.connect("postgresql://demo:demo@127.0.0.1:15432/lab",autocommit=True) as db:
        result=run(db)
    path=ROOT/"run/result.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps(result,indent=2)+"\n",encoding="utf8")
    print(json.dumps({k:v for k,v in result.items() if k not in ("receipts","acknowledged")}))
