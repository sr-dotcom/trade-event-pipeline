# Azure full-run results

This page records the full run: 50,000 synthetic events through Event Hubs, Bronze, Silver, current state and Gold on Databricks serverless compute. Date: 2026-11-05. The first small run is on [the probe page](azure-probe-results.md).

The run used [`notebooks/azure_run.py`](../notebooks/azure_run.py). The generator wrote the known answer before the run. The results below were copied from the notebook and shortened. They hold no secret and no account identifier.

## What ran

| Step | What happened |
|---|---|
| Send | A laptop sent events 0 to 24,999 to partition 0 of the hub, then a pause, then events 25,000 to 49,999. |
| Read | Bronze read the hub through the Kafka endpoint, with a checkpoint on storage and a limit of 10,000 events per micro-batch. |
| Rebuild | A second lake was built from the Event Hubs Capture archive and compared with the first. |

## Results

| Check | Result | What it shows |
|---|---|---|
| R1 | PASS, seen in the checkpoint | Bronze read the first half from Kafka and wrote a checkpoint on storage. It ended at offset 25,000. This page has no printed counts for R1. |
| R2 | PASS (50,000 in, 48,630 Silver, 920 quarantine, 450 duplicates, 843 late, 34,380 trades, 32,311 active, 0 lost) | The second run read the second half. The counts equal the local run. |
| R3 | PASS (50,000 rows, offsets 0 to 49,999, none twice, none missing) | Every Kafka offset is in Bronze once. |
| R4 | PASS (10 of 10 lines) | Bronze, Silver, quarantine, duplicates and current state equal the known answer that the generator wrote, including the quarantine reasons and 0 current-state mismatches. The script does not read Gold. |
| R5 | PASS (50,000 events in the archive, 6 of 6 tables the same) | A lake rebuilt from the Capture archive equals the Kafka lake. Bronze is compared on the columns both sources have. Gold is compared on its latest version. |

The checkpoint on storage lists six micro-batches. Their end offsets on partition 0 are 10,000, 20,000, 25,000, 35,000, 45,000 and 50,000. This shows two things. The limit of 10,000 events per batch worked. The run after the pause started at 25,000, where the first run ended.

The 50,000 events include 463 trades whose versions arrive out of order (`version_inversion_trades` in the generator's output). R4 found 0 current-state mismatches, so every one of them ended on its newest version.

## What went wrong

The first attempts failed in four places. [FAILURES.md](../FAILURES.md) has the details.

- The code folder `scripts` was not uploaded, so an import failed.
- `awaitTermination()` never returned on serverless, although the stream had finished. The first attempt waited more than 23 minutes, and a second attempt hung the same way. A loop that checks `isActive` replaced it.
- Serverless does not allow the `avro` format as a streaming source. The rebuild reads the archive in one batch instead.
- A notebook keeps old modules in memory after the files change. A Python restart is needed.

## Not shown

- Where the Databricks cost came from. See [What it cost](#what-it-cost).
- A rebuild from the archive was run as one batch. A rebuild as a stream is not possible on serverless.
- One partition holds all events. More than one partition is not tested.
- Access control. A denied-access test was not run.
- The Gold report against an independent calculation. `tests/test_gold.py` does that on a laptop and in GitHub Actions.

## What it cost

The probe and the full run (5 and 6 November, UTC days) cost about 7.2 USD, measured with Azure Cost Management on 2026-11-07: Azure Databricks 6.0, Event Hubs 0.8, NAT gateway 0.4, virtual network 0.1, storage 0.01. All days of the project since 30 October cost about 10.0 USD of a 40 USD budget. The Databricks part probably includes the two hung attempts of R2 and the idle time of the notebook. This was not separated (UNVERIFIED).

| Service | 5 and 6 Nov (probe and full run) |
|---|---|
| Azure Databricks (serverless compute) | about 6.0 USD |
| Event Hubs | about 0.8 USD |
| NAT gateway | about 0.4 USD |
| Virtual network | about 0.1 USD |
| Storage | about 0.01 USD |

The budget alert only sends an email. The teardown after each run is the real cost control.

## Why Gold has 3 versions

The local run has 2 Gold versions and the Azure run has 3. This is expected, and a laptop run reproduces it.

- The first half (25,000 events) published version 1 at the first publish time.
- Late events in that half changed the numbers, so the same run published version 2 at its last ingest time.
- The second run (all 50,000 events) published version 3. Old versions are never changed.
- A single run has no half-data stage, so it ends with 2 versions.

The same split run on a laptop gave the same 3 versions in 2 Delta commits. Its latest version equals the single run. `tests/test_gold_split_run.py` pins this: no gap in the version numbers, no fewer versions than a single run, and the same latest report.

## Resources and teardown

The hub existed from 17:05 to 21:57 (4 hours 52 minutes). The planned limit was 3 hours. The run went over it, because the first R2 attempts hung. The Unity Catalog objects were deleted first, then the Event Hubs namespace, then the resource group.
