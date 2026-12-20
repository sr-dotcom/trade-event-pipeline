# Architecture

This page explains how the pipeline is built and why. For commands, see the [guide](guide.md).

![Data flow: Generator to Event Hubs to Bronze, then Silver, Quarantine and Duplicates. Silver feeds Current state and the Gold report, and the reconciliation script checks Current state. The Capture archive feeds a batch rebuild of Bronze. Three cards list the results, the cost, and the scope and limits.](images/architecture.png)

How to read the picture:

- The line in each box says what the box holds or does. The 50,000-event run (2026-11-05) showed every box working: the Generator on a laptop, and everything after it on Azure. The run published three numbered Gold versions, and the rebuild gave the same latest report. The numbers in Gold were not checked against an independent answer on Azure. See [the run results](azure-run-results.md).
- The dashed purple line is the rebuild. It reads the Capture archive in one batch and builds a new lake. Its tables equal the Kafka lake: Bronze on the columns that both sources have, Gold on its latest version.
- The three cards under the diagram list the results, the cost, and the scope and limits.
- The animation in the [interactive walkthrough](https://sr-dotcom.github.io/trade-event-pipeline/) shows the design. The numbers come from the real run, not from live data.
- The arrow into the reconciliation script (`scripts/compare.py`) starts at Current state. The script also reads Bronze, Silver, Quarantine and Duplicates. It does not read Gold.

To change the picture, edit `images/architecture.archify.json`. Then build the page with the Archify tool: `node bin/archify.mjs deliver dataflow docs/images/architecture.archify.json docs/index.html --quality showcase`. Archify 2.16.0 made this page. The tool cannot set the page title or a link, so both are edits by hand in `docs/index.html`: the `<title>` line, and the link to this repository at the end of the `subtitle` line. Set them again after each build. The PNG is a screenshot of the page without its buttons.

## The idea

A generator creates synthetic trade events and injects known faults: duplicates, late events, out-of-order events, bad records and conflicts. The generator also writes a **known answer** file. It lists how many records each table must hold, and the expected state of each trade. It does not cover Gold.

The pipeline runs. A separate script then compares Bronze, Silver, quarantine, duplicates and current state with the known answer files. The script does not use any count that the pipeline made about itself. This is the main check in this project. It is independent of the pipeline code, not of the generator, because the same generator makes the events and the known answer. The script does not read Gold. `tests/test_gold.py` compares the Gold report with an independent calculation instead.

## Layers

| Layer | Table | What it holds |
|---|---|---|
| Bronze | `bronze` | Every raw line, good or bad. |
| Silver | `silver` | One row per valid event, with typed columns and an `is_late` flag. |
| Quarantine | `quarantine` | Records that failed a check. Each row has a `reason`. |
| Duplicates | `duplicates` | Repeated deliveries of the same event. They are counted, not lost. |
| Current state | `current_state` | One row per trade: the event with the highest `trade_version`. `is_active` is false for a cancelled trade. |
| Gold | `gold_report` | Active trades, total quantity and notional per book and currency, with a numbered `report_version`. |

### Columns

| Table | Columns |
|---|---|
| `bronze` | `value` (the raw JSON text), `ingest_time`, `source`, `bronze_id`. Events from Kafka also keep `kafka_time`, `kafka_partition` and `kafka_offset`. |
| `silver` | The 12 contract fields as typed columns (`event_id`, `trade_id`, `trade_version`, `action`, `instrument_id`, `counterparty_id`, `book_id`, `side`, `quantity`, `price`, `currency`, `event_time_utc`), plus `ingest_time`, `source` and `is_late`. |
| `quarantine` | `value`, `ingest_time`, `source`, `reason`, `kept_bronze_id`, `differing_fields`. The last two are set only for a conflict. |
| `duplicates` | `event_id`, `value`, `ingest_time`, `source`. |
| `current_state` | The `silver` columns, plus `is_active`. |
| `gold_report` | `cutoff`, `report_version`, `published_at`, `book_id`, `currency`, `active_trades`, `total_quantity`, `notional`. |

Every Bronze row ends in exactly one of Silver, Quarantine or Duplicates. The comparison script checks this.

## Rules

1. **Quarantine reasons.** A record goes to quarantine as `missing_field`, `bad_value`, `unknown_reference` or `event_id_conflict`. The checks run in this order, so a missing field is never tested for a bad value.
2. **Duplicates and conflicts.** The first arrival of an `event_id` wins. A later row with the same content is a duplicate. A later row with different content is a conflict. The conflict row stores the `bronze_id` of the row that stayed and the names of the fields that differ.
3. **Version order wins.** For each trade, the highest `trade_version` is the current state. A late event with a lower version never replaces a newer one.
4. **Late events are kept.** An event is late when `ingest_time` is more than 5 minutes after `event_time_utc`. The pipeline flags it with `is_late = true` and never drops it.
5. **Gold versions are append-only.** The report counts trades up to a cut-off time and events that arrived by a publish time. A late event can change a report that is already published. Then a new version is added. An old version is never changed. Publishing the same numbers again adds nothing.

## How events enter

- **`ingest_time`** is the `arrival_time_utc` value in the JSON. The generator puts its late and out-of-order faults there. If the JSON has no such value, the Kafka timestamp is used.
- **`bronze_id`** is a 64-bit hash of the raw text. It is the same on every run and on every source. Two identical lines share one id. Silver treats the second one as a duplicate.
- **Incremental read.** Bronze reads new events only and saves its place in a checkpoint. A run stops when it has read everything (`availableNow`). The pipeline is not a continuous stream.
- **Recompute.** Silver, quarantine, duplicates, current state and Gold are recomputed from all of Bronze on each run. Only Gold keeps its old rows.

## Sources

| Source | Status |
|---|---|
| A folder of NDJSON files | Used for the local run. Tested. |
| Event Hubs through the Kafka endpoint | Tested with stand-ins, then on Azure: 100 events in one batch (the probe), and 50,000 events as a stream with a checkpoint (the full run, R2 and R3). |
| Event Hubs Capture archive (Avro) | Tested on a synthetic archive, then on Azure: one real file, whose 100 rows matched the Kafka rows (the probe), and a rebuild of all six tables from the archive of 50,000 events (the full run, R5). |

## Rebuild

Locally, the raw event file is the archive. `src/pipeline/replay.py` deletes every table and the checkpoint, rebuilds from the raw file, and compares a fingerprint of each table before and after. All six tables must be the same. The rebuild also deletes the Gold version history and creates it again. On Azure, the Capture archive plays the role of the raw file. The full run built a second lake from it, and the six tables were the same (R5).

## Where each part lives

| Part | Path |
|---|---|
| Generator and known answer | `src/generator/generate.py` |
| Sender to Event Hubs | `src/generator/send.py` |
| Bronze, Silver, current state, Gold | `src/pipeline/` |
| Local run and rebuild | `src/pipeline/run_local.py`, `src/pipeline/replay.py` |
| Comparison with the known answer | `scripts/compare.py` |
| Configuration | `config/faults.toml`, `config/pipeline.toml` |
| Azure scripts | `infra/setup.ps1`, `infra/teardown.ps1` |

See [DECISIONS.md](../DECISIONS.md) for the reason behind each choice.
