# ⚡ Post Fiat Task Node — Signal Consumer

> Ingests, validates, and routes JSON signals from off-chain sensors
> (Yield Sentinel, Validator Health Dashboard) to simulate on-chain
> coordination until the live Post Fiat SDK ships.

**Status:** Live SDK pending. All network submissions are
`INTEGRATION STUB` no-ops. Validation, routing, and state mutation
run end-to-end today with zero external dependencies.

---

## Architecture

```
Off-chain sensors
  pf_alerts.jsonl          validator_signals.jsonl
  (Yield Sentinel)         (Health Dashboard)
         │                          │
         └──────────┬───────────────┘
                    ▼
         ┌─────────────────────┐
         │  TaskNodeConsumer   │
         │                     │
         │  1. parse JSON      │
         │  2. SchemaValidator │  ← rejects before routing
         │  3. Deduplicator    │  ← signal_id set
         │  4. SignalRouter    │  ← (schema, signal_type) → handler
         │  5. Handler         │  ← mutates MockNodeState
         │  6. Persist         │  ← consumer_tasks.jsonl
         └──────────┬──────────┘
                    │
         ┌──────────▼──────────┐
         │   MockNodeState      │   in-memory; serialisable to JSON
         │   positions{}        │
         │   validators{}       │
         │   task_log[]         │
         │   consensus_at_risk  │
         └──────────────────────┘
                    │
         [INTEGRATION STUB] ──► Post Fiat Task Network
```

---

## Signal Schemas Supported

| Schema Version | Source | Key Fields |
|---|---|---|
| `pf-signal-v1` | Yield Sentinel | `signal_type`, `severity`, `protocol`, `pool_id`, `position_usd`, `drift_pct` |
| `pf-validator-signal-v1` | Health Dashboard | `signal_type`, `severity`, `node_id`, `unl_health_summary` |
| `pf-task-v1` | Hive Mind | `task_type`, `priority`, `source_signal_id`, `confidence` |

All three schemas are validated against required-field sets, enum allow-lists,
and numeric-type guards before any routing occurs.

---

## Routing Table

### Yield Signals (`pf-signal-v1`)

| Signal Type | CRITICAL action | WARNING action |
|---|---|---|
| `APY_DRIFT` | `QUEUE_REBALANCE_VOTE` | `MONITOR` |
| `TVL_DECLINE` | `QUEUE_REBALANCE_VOTE` | `MONITOR` |
| `UTILIZATION_SPIKE` | `STAGE_EXIT` | `MONITOR` |
| `MATURITY_COUNTDOWN` | `INITIATE_ROLLOVER` | `MONITOR` |
| `POSITION_DRIFT` | `RECONCILE_POSITION` | `MONITOR` |
| `LIQUIDITY_DROP` | `HALT_DEPOSITS` | `MONITOR` |

### Validator Signals (`pf-validator-signal-v1`)

| Signal Type | CRITICAL action | WARNING action |
|---|---|---|
| `NODE_JAILED` | `SUBMIT_UNJAIL_PROPOSAL` | — |
| `UNL_CONSENSUS_RISK` | `EMERGENCY_ESCALATION` | — |
| `MISSED_BLOCKS` | `FLAG_FOR_REVIEW` | `INCREASE_MONITORING` |
| `HIGH_LATENCY` | `ALERT_OPERATOR` | `INCREASE_MONITORING` |
| `UPTIME_DROP` | `ALERT_OPERATOR` | `INCREASE_MONITORING` |
| `SYNC_LAG` | `ALERT_OPERATOR` | `INCREASE_MONITORING` |
| `PEER_ISOLATION` | `REQUEST_PEER_BOOTSTRAP` | `INCREASE_MONITORING` |

### Task Payloads (`pf-task-v1`)
All types → `STATE_SYNC` (no new task emitted; prevents feedback loops).

---

## Quick Start

```bash
# Zero dependencies

# Run built-in fixtures (imports test_consumer.FIXTURE_SIGNALS)
python signal_consumer.py

# Full test suite (10 tests, assertion output)
python test_consumer.py

# Verbose — also prints every task record as JSON
python test_consumer.py --verbose

# Tail a live Yield Sentinel feed
python signal_consumer.py --watch pf_alerts.jsonl

# Tail a live Health Dashboard feed
python signal_consumer.py --watch validator_signals.jsonl

# Read from stdin (pipe from any source)
cat pf_alerts.jsonl | python signal_consumer.py --stdin

# Print final node state after processing
python signal_consumer.py --emit-state
```

---

## Sample Task Record Output

```json
{
  "task_id":          "3f8a2c1d-...",
  "source_signal_id": "fix-morpho-util-002",
  "schema_version":   "pf-signal-v1",
  "signal_type":      "UTILIZATION_SPIKE",
  "severity":         "CRITICAL",
  "action":           "STAGE_EXIT",
  "target":           "Morpho:0xBEEF01735c132Ada46AA9aA4c54623cAA92A64CB",
  "outcome_summary":  "CRITICAL UTILIZATION_SPIKE on Morpho. Simulated STAGE_EXIT. [STUB: would POST to PF_TASK_ENDPOINT]",
  "simulated":        true,
  "created_at":       "2025-11-14T09:00:01Z"
}
```

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `PF_CONSUMER_LOG` | `consumer_tasks.jsonl` | Append-only task output log |
| `PF_TASK_ENDPOINT` | — | **[INTEGRATION STUB]** Live task network URL |
| `PF_AUTH_TOKEN` | — | **[INTEGRATION STUB]** API auth token |
| `PF_VALIDATOR_ID` | — | **[INTEGRATION STUB]** Validator identity |

---

## Replacing Integration Stubs

There is exactly **one** integration stub in `signal_consumer.py`:

```
TaskNodeConsumer._submit_to_network()
```

Uncomment the `urllib.request` block inside that method and set
`PF_TASK_ENDPOINT` + `PF_AUTH_TOKEN`. Every routing handler calls
`_submit_to_network()` implicitly — no handler code changes needed.

---

## Extending with New Signal Types

**New yield signal type:**
1. Add the string to `_SCHEMAS["pf-signal-v1"]["enum_fields"]["signal_type"]`
2. Add an entry to `_decide_yield_action()` mapping it to an action string
3. Call `router.register("pf-signal-v1", "NEW_TYPE", _severity_splitter(...))` in `_build_default_router()`

**Entirely new schema:**
1. Add a schema entry to `_SCHEMAS`
2. Write handler functions
3. Register them in `_build_default_router()`

No changes to `_validate()`, `SignalRouter`, or `TaskNodeConsumer`.

---

## Full Stack

```
Pendle / Morpho / Maple / HLP APIs
          │
          ▼
  Yield Sentinel          Validator Health Dashboard
  pf_yield_sentinel.py    validator_health.py
          │                        │
          └──────────┬─────────────┘
                     │  pf_alerts.jsonl / validator_signals.jsonl
                     ▼
          Task Node Signal Consumer     ← YOU ARE HERE
          signal_consumer.py
                     │
                     ├──► MockNodeState (in-memory ledger)
                     ├──► consumer_tasks.jsonl (persisted)
                     └──► [STUB] Post Fiat Task Network
                                │
                         Hive Mind agent
                         hive_mind.py
```

---

## File Structure

```
pf-signal-consumer/
├── signal_consumer.py      ← consumer, validator, router, handlers
├── test_consumer.py        ← 10 tests + fixture signals
├── consumer_tasks.jsonl    ← auto-created on first run
├── .env.example
└── README.md
```

*Post Fiat Task Node Signal Consumer — the coordination bridge between off-chain sensors and on-chain task execution.*
