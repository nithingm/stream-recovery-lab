# Stream Recovery Lab

**[Follow payment #1501](https://nithingm.github.io/stream-recovery-lab/?payment=1501)** · [Inspect a broker outage](https://nithingm.github.io/stream-recovery-lab/?payment=2201) · [Break the ledger](https://nithingm.github.io/stream-recovery-lab/#verify)

One Kafka message. Two database deliveries. **One $100.81 posting.**

[Check your run](https://nithingm.github.io/stream-recovery-lab/#method) against the same drill. Open the v2 `run/result.json` from Docker or try [run 4](https://github.com/nithingm/stream-recovery-lab/actions/runs/48935015432). The browser checks each offset, receipt, amount, replay flag and recovery interval, then lets you replay the file and audit its ledger. It expects this exact single-replay scenario. A match demonstrates internal consistency and cannot authenticate a recording.

| Time | Evidence |
| ---: | --- |
| 10.955 s | Producer enqueued payment #1501. Kafka assigned offset 1500. |
| 11.046 s | PostgreSQL recorded receipt 1501 and applied the payment. |
| 11.209 s | The controller killed the Flink worker before the next checkpoint. |
| 17.716 s | Receipt 1502 arrived after rollback. Flink had no saved record of this ID. The database rejected the duplicate. |

[![Explore a single payment and its recorded receipts](docs/preview.png)](https://nithingm.github.io/stream-recovery-lab/)

The [container drill](https://github.com/nithingm/stream-recovery-lab/actions/runs/48933925843) matched all 3,000 IDs and amounts across 3,122 deliveries. Posting every delivery would have overstated the balance by **$30,740.58**. Try it in the audit tab and inspect any difference.

The explorer replays [recorded offsets and receipts](docs/events.json). The exactly-once guarantee covers the [ledger transaction](schema.sql) in this single-worker experiment. The manager, checkpoint volume and database survived.

[Compare runs](https://nithingm.github.io/stream-recovery-lab/#method) · [Replay run 4](https://nithingm.github.io/stream-recovery-lab/?recording=4&payment=1501) · [Flink job](src/main/java/lab/RecoveryJob.java) · [Controller](benchmark.py) · [Measurement protocol](PROTOCOL.md)

## Reproduce the drill

Use the [GitHub workflow](.github/workflows/drill.yml) or the [isolated Docker Compose instructions](PROTOCOL.md#reproduce-the-drill). For the explorer alone, run `python -m http.server 8080 --bind 127.0.0.1 --directory docs` and open http://127.0.0.1:8080/.
