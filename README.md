# Trade Event Pipeline

**A streaming pipeline on Azure that keeps trade data accurate when events arrive late, duplicated or out of order. A separate script checks its output against precomputed results.**

In trading, a record that is counted twice or arrives late distorts every figure that depends on it. This pipeline removes duplicates, applies the newest version of each trade, quarantines invalid records with a documented reason, and keeps every version of its reports.

Built by Naga Sathwik Reddy Gona as a portfolio project on synthetic data, with Claude Code as a coding assistant.

[![CI](https://github.com/sr-dotcom/trade-event-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/sr-dotcom/trade-event-pipeline/actions/workflows/ci.yml)
[Interactive walkthrough](https://sr-dotcom.github.io/trade-event-pipeline/) · [One-page summary (PDF)](docs/summary.pdf) · [Run results](docs/azure-run-results.md) · [Architecture](docs/architecture.md) · [Claims and evidence](docs/claims.md)

![Data flow: Generator to Event Hubs to Bronze, then Silver, Quarantine and Duplicates. Silver feeds Current state and the Gold report, and the reconciliation script checks Current state. The Capture archive feeds a batch rebuild of Bronze. Three cards list the results, the cost, and the scope and limits.](docs/images/architecture.png)

## Results

The first four results come from a full run on Azure Event Hubs and Azure Databricks.

| Test | Result |
|---|---|
| Completeness: 50,000 synthetic events from Event Hubs to Databricks | All events processed, none lost |
| Reconciliation with precomputed results | All 10 checks passed, including the version, action and quantity of all 34,380 trades |
| Rebuild from the archive | All 6 tables match the originals; Bronze was compared on the columns that the stream and the archive share, Gold on its latest version |
| Restart after a planned stop | Processing resumed from the checkpoint, and every event was stored exactly once |
| Automated tests | 185 tests, run on every push with GitHub Actions |
| Cost | About $10 for the whole project; the Azure resource group was deleted after each run |

## Data quality rules

- **Duplicates** are counted once, and each repeat is listed.
- **Late events** are flagged and never dropped. The newest version of a trade wins, regardless of arrival order.
- **Invalid records** move to a quarantine table with a documented reason. Nothing is deleted.
- **Reports** are versioned. Changed numbers create a new version, and earlier versions are never edited.

In the full run, the pipeline handled 450 duplicates, 843 late events, 463 trades with versions out of order and 920 invalid records.

## How it works

A generator creates 50,000 synthetic trade events together with the expected results. The events go to Event Hubs, and Capture archives a copy of each one. Databricks loads them into Bronze and sorts them into Silver, Quarantine and Duplicates. Current state keeps the newest version of each trade, and Gold builds the versioned reports.

A separate reconciliation script then compares Bronze, Silver, Quarantine, Duplicates and Current state with the expected results: row counts, late events, quarantine reasons, and the version, action and quantity of every trade. It does not rely on any count that the pipeline reports about itself.

Gold is verified by a unit test, which compares the report with an independent calculation on the same 50,000 events. That test runs locally and in GitHub Actions, not on Azure.

## Scope and limitations

- **Synthetic data.** One generator creates the events, the faults and the expected results. The tests confirm that the pipeline works as designed; they do not cover real market feeds.
- **Simulated lateness.** The generator sets the arrival time of each event. On Azure, the events were sent in arrival order, in two bursts, rather than at those times.
- **Scale.** Tested on Azure with 50,000 events and one partition. Only Bronze is incremental; each run recomputes the later tables. Larger volumes and more partitions have not been tested.
- **Archive rebuild.** A rebuild processes the whole archive at once, so it reproduces the latest Gold version but not every earlier one.
- **Latency and security.** The pipeline reads in small batches rather than in real time. Access-control testing, production deployment and regulatory compliance are out of scope.

[Claims and evidence](docs/claims.md) lists the proof behind these results and what was not tested.

## Key terms

- **Event Hubs:** the Azure service that receives the stream of events. **Capture:** its automatic archive of every event.
- **Bronze, Silver, Gold:** raw events, validated events and reports.
- **Quarantine:** invalid records with the reason. **Current state:** the newest version of each trade.
- **Expected results**, called the "known answer" in the detailed documents: files that the generator writes before the run. They state how many records each table must hold and the final version, action and quantity of every trade. They do not cover Gold.

## Technology

Azure Event Hubs (Kafka endpoint and Capture), Azure Databricks serverless, Unity Catalog with a managed identity, Delta Lake, PySpark Structured Streaming with checkpoints, PowerShell setup and teardown scripts, pytest and GitHub Actions.

## Documentation

- [Run results](docs/azure-run-results.md): what ran on Azure, the issues found and the cost
- [Guide](docs/guide.md): local setup, commands and reference
- [Architecture](docs/architecture.md): design and rules
- [Decisions](DECISIONS.md) and [Failures](FAILURES.md): the reasoning behind each choice, and each failure with its fix

## License

Apache License 2.0. See [LICENSE](LICENSE).
