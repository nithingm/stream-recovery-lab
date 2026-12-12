# Reproducing the recovery drill

## Receipt capture

[Run 3](https://github.com/nithingm/stream-recovery-lab/actions/runs/48933925843) captured the [transaction evidence](docs/events.json). Each entry in `acknowledged` contains a Kafka offset, payment ID and enqueue time in milliseconds. The producer records the offset on acknowledgement. The time is the original enqueue time. Each `receipts` row contains a sequence number, payment ID, amount in cents, database observation time in milliseconds, Flink state hit and database insert flag. Times are relative to the controller start on a single host.

The chart counts applied receipts against these timestamps. Controller milestones are polled separately. The shaded windows run from kill request to first observed new posting and from broker offline to queue drained. The selected payment replay pauses on each receipt. The public controls change local projections only.

## Initial runs


| Observation | [Run 1](https://github.com/nithingm/stream-recovery-lab/actions/runs/48932629727) | [Run 2](https://github.com/nithingm/stream-recovery-lab/actions/runs/48932909465) |
| --- | ---: | ---: |
| Flink checkpoint restored | 3 | 3 |
| Kill request to first observed new posting | 5.403 s | 8.375 s |
| Kill request to worker backlog cleared | 5.654 s | 8.628 s |
| Broker restart request to queue drained | 9.753 s | 12.779 s |
| Steady batch payments per second | 2,933.5 | 1,473.9 |
| Steady batch p95 | 483.16 ms | 784.40 ms |
| Full run p95 including failures | 12.70 s | 15.66 s |
| Posted exactly once | 3,000 / 3,000 | 3,000 / 3,000 |

[Run 1 data](docs/result.json) and [run 2 data](docs/repeat.json) are the JSON artifacts from the linked workflows. Run 2 also verified all deliberate duplicate IDs and tested a conflicting amount inside a rolled-back transaction. Both ordered ledgers had the same SHA-256 digest. The browser recomputes this fingerprint from the deterministic producer manifest. Try swapping two amounts to see why a correct count and sum can hide a mismatch.

## How the failure drill works

1. **Write.** An idempotent Kafka producer enqueues synthetic payments on one partition. The [Flink job](src/main/java/lab/RecoveryJob.java) snapshots source offsets and keyed amount state every four seconds. It checks repeated IDs against the first amount.
2. **Crash after commit.** A one-shot database flag pauses the sink after the first commit for ID 1,501. The [controller](benchmark.py) waits for the commit, kills only the lab TaskManager and queues payments while it is down. The manager and checkpoint volume survive.
3. **Prove recovery.** The controller reads the restored checkpoint ID from Flink. Repeating ID 1 must hit pre-crash keyed state. Replaying ID 1,501 must miss that state and hit the database uniqueness check. The [PostgreSQL function](schema.sql) writes the ledger and aggregate atomically, then records each delivery for audit. Only a fresh ID updates the balance.
4. **Interrupt Kafka.** The broker stops cleanly with its disk intact. The producer buffers 800 payments in memory for at least three seconds and reconnects on restart. Another 120 duplicate messages exercise the ledger after recovery.
5. **Reconcile.** The controller compares every ID and amount with the independent manifest, verifies the aggregate and delivery counts, queries Prometheus for the final payment count and checks six provisioned Grafana panels. The run fails if an assertion fails.

The exactly-once claim applies to ledger effects in this experiment. Transport can redeliver, and delivery audit rows intentionally repeat. One broker, one worker, a surviving manager, stable IDs and durable PostgreSQL are assumed. The experiment does not cover producer loss, total cluster loss or nontransactional external effects. Keyed state grows with distinct IDs. Production use would require a retention policy and capacity testing.

Timing uses one synthetic batch after a warm-up payment. Throughput divides 1,499 payments by elapsed time until the batch is observed in the database. The controller polls roughly every 250 ms. P95 uses the nearest rank of client enqueue to database insertion timestamps on the same host. These are small shared-runner observations with visible variance. The public replay connects measured milestones and cannot control infrastructure.

## Reproduce the drill

Run the [Recovery drill workflow](.github/workflows/drill.yml) manually, or use an empty, dedicated Docker Compose project with Java 17, Maven 3.9 and Python 3.12. The controller stops the broker and kills the worker within that project. The commands below assume a fresh Python virtual environment.

```sh
python -m pip install -r requirements.txt
python -m unittest -v
mvn -B -ntp package
docker compose up -d --build --wait --wait-timeout 180
python -u benchmark.py
```

Inspect `run/result.json`, [Flink](http://127.0.0.1:18081), [Prometheus](http://127.0.0.1:19090) and [Grafana](http://127.0.0.1:13000/d/recovery). The static demo credentials are for this loopback-only lab. Save any results you want to retain. To discard the disposable lab and its volumes, use `docker compose down --volumes` from this checkout before replaying.

For the public replay alone, run `python -m http.server 8080 --bind 127.0.0.1 --directory docs` and open http://127.0.0.1:8080/. The [browser checks](checks/browser.py) exercise playback, the second artifact, mobile layouts and three altered manifests. The interface bundles [Inter under the SIL Open Font License](docs/FONT-LICENSE.txt).
