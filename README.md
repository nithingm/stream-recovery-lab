# Stream Recovery Lab

A real Kafka, Flink and PostgreSQL failure drill. The controller kills the Flink worker just after a payment commits, restarts it from a checkpoint, then stops Kafka while the producer is writing. The job must reconcile every ID and amount, prove replay and verify monitoring before it can publish a result.

[Inspect the drill](.github/workflows/drill.yml) · [Flink job](src/main/java/lab/RecoveryJob.java) · [Transaction boundary](schema.sql) · [Assertions](benchmark.py)
