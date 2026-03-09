"""
test_consumer.py
────────────────
Feeds the TaskNodeConsumer sample outputs from the Yield Sentinel and
Validator Health Dashboard, then asserts expected routing outcomes.

Fixture signals are exact copies of the payloads those modules produce,
with stable UUIDs substituted so tests are deterministic.

Run:
    python test_consumer.py           # full test suite with assertion output
    python test_consumer.py --verbose # also prints every task record as JSON
"""

from __future__ import annotations

import json
import sys
from signal_consumer import (
    TaskNodeConsumer,
    MockNodeState,
    ValidationError,
    _validate,
)

# ─────────────────────────────────────────────────────────────────────────────
# FIXTURE SIGNALS
# Exact schema outputs from Yield Sentinel and Validator Health Dashboard.
# ─────────────────────────────────────────────────────────────────────────────

FIXTURE_SIGNALS: list[dict] = [

    # ── 1. Yield Sentinel — CRITICAL APY drift (Pendle) ──────────────────────
    {
        "signal_id":          "fix-pendle-apy-001",
        "schema_version":     "pf-signal-v1",
        "signal_type":        "APY_DRIFT",
        "severity":           "CRITICAL",
        "protocol":           "Pendle",
        "pool_id":            "0x9eC4c502D989F04Ba697FDC5E72a7EA867BB6aCF",
        "pool_name":          "Pendle PT-sUSDE/USDC",
        "metric_name":        "apy_current",
        "current_value":      6.84,
        "threshold_value":    7.6,
        "baseline_value":     9.5,
        "drift_pct":          -28.0,
        "position_usd":       5500.0,
        "maturity_iso":       "2025-11-19T00:00:00Z",
        "days_to_maturity":   5.0,
        "timestamp":          "2025-11-14T09:00:00Z",
        "recommended_action": "CRITICAL APY compression. Consider exiting and redeploying.",
        "is_stale_data":      False,
        "metadata":           {"schema_version": "pf-signal-v1"},
    },

    # ── 2. Yield Sentinel — CRITICAL utilization spike (Morpho) ──────────────
    {
        "signal_id":          "fix-morpho-util-002",
        "schema_version":     "pf-signal-v1",
        "signal_type":        "UTILIZATION_SPIKE",
        "severity":           "CRITICAL",
        "protocol":           "Morpho",
        "pool_id":            "0xBEEF01735c132Ada46AA9aA4c54623cAA92A64CB",
        "pool_name":          "Morpho USDC/wstETH",
        "metric_name":        "utilization_ratio",
        "current_value":      0.93,
        "threshold_value":    0.90,
        "baseline_value":     0.60,
        "drift_pct":          55.0,
        "position_usd":       4000.0,
        "maturity_iso":       None,
        "days_to_maturity":   None,
        "timestamp":          "2025-11-14T09:00:01Z",
        "recommended_action": "Stage exit immediately. Do not add capital.",
        "is_stale_data":      False,
        "metadata":           {},
    },

    # ── 3. Yield Sentinel — WARNING TVL decline (Maple) ───────────────────────
    {
        "signal_id":          "fix-maple-tvl-003",
        "schema_version":     "pf-signal-v1",
        "signal_type":        "TVL_DECLINE",
        "severity":           "WARNING",
        "protocol":           "Maple",
        "pool_id":            "0x00e0c1ea2085e30e5233e98cfa940ca8cbb1b0b7",
        "pool_name":          "Maple USDC Cash Management",
        "metric_name":        "tvl_usd",
        "current_value":      72_000_000.0,
        "threshold_value":    72_000_000.0,
        "baseline_value":     80_000_000.0,
        "drift_pct":          -10.0,
        "position_usd":       3500.0,
        "maturity_iso":       None,
        "days_to_maturity":   None,
        "timestamp":          "2025-11-14T09:00:02Z",
        "recommended_action": "Watch for further outflows over next 24h.",
        "is_stale_data":      False,
        "metadata":           {},
    },

    # ── 4. Validator Health Dashboard — CRITICAL missed blocks ─────────────────
    {
        "signal_id":          "fix-val-missed-004",
        "schema_version":     "pf-validator-signal-v1",
        "signal_type":        "MISSED_BLOCKS",
        "severity":           "CRITICAL",
        "node_id":            "pf1val_e5f6a1b2c3d4",
        "moniker":            "p2p-validator",
        "metric_name":        "miss_rate_pct",
        "current_value":      17.4,
        "threshold_value":    15.0,
        "baseline_value":     0.0,
        "drift_pct":          0.0,
        "timestamp":          "2025-11-14T09:00:03Z",
        "recommended_action": "Investigate signing key and consensus loop.",
        "is_stale_data":      False,
        "unl_health_summary": {
            "total_nodes":      8,
            "healthy_nodes":    5,
            "degraded_nodes":   2,
            "critical_nodes":   1,
            "unl_quorum_pct":   78.3,
            "consensus_at_risk": False,
        },
        "metadata": {},
    },

    # ── 5. Validator Health Dashboard — CRITICAL UNL consensus risk ────────────
    {
        "signal_id":          "fix-unl-risk-005",
        "schema_version":     "pf-validator-signal-v1",
        "signal_type":        "UNL_CONSENSUS_RISK",
        "severity":           "CRITICAL",
        "node_id":            "pf1val_UNL_AGGREGATE",
        "moniker":            "UNL-Aggregate",
        "metric_name":        "unl_quorum_pct",
        "current_value":      47.3,
        "threshold_value":    67.0,
        "baseline_value":     100.0,
        "drift_pct":          -52.7,
        "timestamp":          "2025-11-14T09:00:04Z",
        "recommended_action": "Escalate to protocol team immediately.",
        "is_stale_data":      False,
        "unl_health_summary": {
            "total_nodes":      8,
            "healthy_nodes":    3,
            "degraded_nodes":   1,
            "critical_nodes":   4,
            "unl_quorum_pct":   47.3,
            "consensus_at_risk": True,
        },
        "metadata": {},
    },

    # ── 6. Hive Mind — task payload state sync (REBALANCE) ────────────────────
    {
        "signal_id":          "fix-task-rebalance-006",
        "schema_version":     "pf-task-v1",
        "signal_type":        "REBALANCE_TASK",
        "task_id":            "task-abc-001",
        "task_type":          "REBALANCE_TASK",
        "severity":           "CRITICAL",
        "priority":           "URGENT",
        "validator_id":       "pf1val_operator_001",
        "source_signal_id":   "fix-morpho-util-002",
        "protocol":           "Morpho",
        "pool_id":            "0xBEEF01735c132Ada46AA9aA4c54623cAA92A64CB",
        "position_usd":       4000.0,
        "confidence":         0.90,
        "rationale":          "CRITICAL UTILIZATION_SPIKE. Automated exit warranted.",
        "recommended_action": "EXIT_AND_REDEPLOY",
        "timestamp":          "2025-11-14T09:00:05Z",
        "metadata":           {"schema_version": "pf-task-v1"},
    },

    # ── 7. Validator Health Dashboard — WARNING high latency ──────────────────
    {
        "signal_id":          "fix-val-latency-007",
        "schema_version":     "pf-validator-signal-v1",
        "signal_type":        "HIGH_LATENCY",
        "severity":           "WARNING",
        "node_id":            "pf1val_c3d4e5f6a1b2",
        "moniker":            "chorus-one",
        "metric_name":        "latency_ms",
        "current_value":      412.7,
        "threshold_value":    300.0,
        "baseline_value":     80.0,
        "drift_pct":          415.9,
        "timestamp":          "2025-11-14T09:00:06Z",
        "recommended_action": "Review peering config.",
        "is_stale_data":      False,
        "unl_health_summary": {
            "total_nodes":      8,
            "healthy_nodes":    6,
            "degraded_nodes":   2,
            "critical_nodes":   0,
            "unl_quorum_pct":   85.1,
            "consensus_at_risk": False,
        },
        "metadata": {},
    },
]

# ─────────────────────────────────────────────────────────────────────────────
# ASSERTION HELPERS
# ─────────────────────────────────────────────────────────────────────────────

_PASS = _FAIL = 0
VERBOSE = "--verbose" in sys.argv


def _assert(condition: bool, description: str) -> None:
    global _PASS, _FAIL
    mark = "✓" if condition else "✗  FAIL"
    print(f"  {mark}  {description}")
    if condition:
        _PASS += 1
    else:
        _FAIL += 1


def _section(title: str) -> None:
    print(f"\n{'─'*64}\n  {title}\n{'─'*64}")


# ─────────────────────────────────────────────────────────────────────────────
# TEST CASES
# ─────────────────────────────────────────────────────────────────────────────

def test_schema_validation_pass() -> None:
    _section("TEST 1 — Valid signals pass schema validation")
    for sig in FIXTURE_SIGNALS:
        try:
            _validate(dict(sig))   # copy so fixtures aren't mutated
            _assert(True, f"{sig['schema_version']} / {sig['signal_type']} — accepted")
        except Exception as exc:
            _assert(False, f"{sig['signal_id']} rejected unexpectedly: {exc}")


def test_schema_validation_fail() -> None:
    _section("TEST 2 — Invalid signals are rejected")

    bad_cases = [
        ("missing required field", {"schema_version": "pf-signal-v1", "signal_type": "APY_DRIFT"}),
        ("unknown schema_version", {"schema_version": "pf-unknown-v99", "signal_id": "x",
                                    "signal_type": "X", "severity": "INFO", "timestamp": "T"}),
        ("invalid severity enum",  {**FIXTURE_SIGNALS[0], "severity": "SUPER_CRITICAL",
                                    "signal_id": "bad-sev"}),
        ("non-numeric current_value", {**FIXTURE_SIGNALS[0], "current_value": "not-a-number",
                                       "signal_id": "bad-num"}),
    ]
    for label, payload in bad_cases:
        try:
            _validate(payload)
            _assert(False, f"{label} — should have raised ValidationError")
        except ValidationError:
            _assert(True, f"{label} — correctly rejected")


def test_deduplication() -> None:
    _section("TEST 3 — Duplicate signal_id is dropped")
    consumer = TaskNodeConsumer()
    sig = dict(FIXTURE_SIGNALS[0])

    t1 = consumer.process(sig)
    t2 = consumer.process(sig)   # same signal_id

    _assert(t1 is not None, "First submission accepted")
    _assert(t2 is None,     "Second submission (duplicate) returned None")


def test_yield_critical_routing() -> None:
    _section("TEST 4 — CRITICAL yield signals route to actionable tasks")
    consumer = TaskNodeConsumer()
    state    = consumer.state

    pendle_task = consumer.process(dict(FIXTURE_SIGNALS[0]))  # APY_DRIFT CRITICAL
    morpho_task = consumer.process(dict(FIXTURE_SIGNALS[1]))  # UTIL_SPIKE CRITICAL

    _assert(pendle_task is not None, "Pendle APY_DRIFT task produced")
    _assert(pendle_task.action == "QUEUE_REBALANCE_VOTE",
            f"APY_DRIFT → QUEUE_REBALANCE_VOTE (got {pendle_task.action})")

    _assert(morpho_task is not None, "Morpho UTILIZATION_SPIKE task produced")
    _assert(morpho_task.action == "STAGE_EXIT",
            f"UTILIZATION_SPIKE → STAGE_EXIT (got {morpho_task.action})")

    pendle_key = "Pendle:0x9eC4c502D989F04Ba697FDC5E72a7EA867BB6aCF"
    _assert(pendle_key in state.positions,
            "Pendle position written to state")
    _assert(state.positions[pendle_key].last_severity == "CRITICAL",
            "Position severity recorded as CRITICAL")

    if VERBOSE:
        print("\n  Pendle task:", json.dumps(pendle_task.to_dict(), indent=4))
        print("\n  Morpho task:", json.dumps(morpho_task.to_dict(), indent=4))


def test_yield_warning_routing() -> None:
    _section("TEST 5 — WARNING yield signals route to MONITOR")
    consumer = TaskNodeConsumer()
    task = consumer.process(dict(FIXTURE_SIGNALS[2]))  # Maple TVL WARNING

    _assert(task is not None, "Maple TVL_DECLINE task produced")
    _assert(task.action == "MONITOR", f"TVL WARNING → MONITOR (got {task.action})")
    maple_key = "Maple:0x00e0c1ea2085e30e5233e98cfa940ca8cbb1b0b7"
    _assert(maple_key in consumer.state.positions,
            "Maple position state updated")


def test_validator_critical_routing() -> None:
    _section("TEST 6 — CRITICAL validator signals flag node in state")
    consumer = TaskNodeConsumer()
    task = consumer.process(dict(FIXTURE_SIGNALS[3]))  # MISSED_BLOCKS CRITICAL

    node_id = "pf1val_e5f6a1b2c3d4"
    _assert(task is not None, "Missed blocks task produced")
    _assert(task.action == "FLAG_FOR_REVIEW",
            f"MISSED_BLOCKS → FLAG_FOR_REVIEW (got {task.action})")
    _assert(node_id in consumer.state.validators,
            "Validator entry written to state")
    _assert(consumer.state.validators[node_id].is_flagged is True,
            "Node is_flagged=True")
    _assert(consumer.state.consensus_at_risk is False,
            "consensus_at_risk remains False (quorum 78.3%)")


def test_unl_consensus_risk() -> None:
    _section("TEST 7 — UNL_CONSENSUS_RISK triggers emergency escalation")
    consumer = TaskNodeConsumer()
    task = consumer.process(dict(FIXTURE_SIGNALS[4]))  # UNL quorum 47.3%

    _assert(task is not None, "UNL risk task produced")
    _assert(task.action == "EMERGENCY_ESCALATION",
            f"UNL risk → EMERGENCY_ESCALATION (got {task.action})")
    _assert(consumer.state.consensus_at_risk is True,
            "consumer state consensus_at_risk=True after UNL risk signal")

    if VERBOSE:
        print("\n  UNL task:", json.dumps(task.to_dict(), indent=4))


def test_task_payload_state_sync() -> None:
    _section("TEST 8 — pf-task-v1 payloads sync state without new task emission")
    consumer = TaskNodeConsumer()

    # First populate Morpho position
    consumer.process(dict(FIXTURE_SIGNALS[1]))
    # Then sync a Hive Mind REBALANCE_TASK
    task = consumer.process(dict(FIXTURE_SIGNALS[5]))

    morpho_key = "Morpho:0xBEEF01735c132Ada46AA9aA4c54623cAA92A64CB"
    _assert(task is not None, "Task sync record produced")
    _assert(task.action == "STATE_SYNC", f"task-v1 → STATE_SYNC (got {task.action})")
    _assert(consumer.state.positions[morpho_key].action_taken == "REBALANCE_TASK",
            "Morpho position action_taken updated to REBALANCE_TASK")


def test_full_batch_end_to_end() -> None:
    _section("TEST 9 — Full batch: all 7 fixtures, final state snapshot")
    consumer = TaskNodeConsumer()
    tasks    = consumer.process_batch([dict(s) for s in FIXTURE_SIGNALS])

    _assert(len(tasks) == len(FIXTURE_SIGNALS),
            f"All {len(FIXTURE_SIGNALS)} fixtures produced task records")
    _assert(len(consumer.state.positions)  >= 3, "≥3 positions in state")
    _assert(len(consumer.state.validators) >= 2, "≥2 validators in state")
    _assert(len(consumer.state.task_log)   == len(FIXTURE_SIGNALS),
            "task_log length matches fixture count")
    _assert(consumer.state.consensus_at_risk is True,
            "consensus_at_risk=True after UNL risk fixture")

    if VERBOSE:
        print("\n  Final state:\n", consumer.state.to_json())


def test_malformed_json_string() -> None:
    _section("TEST 10 — Malformed JSON string is dropped gracefully")
    consumer = TaskNodeConsumer()
    result   = consumer.process("{not valid json :::}")
    _assert(result is None, "Malformed JSON returns None without raising")


# ─────────────────────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print(f"\n{'═'*64}")
    print("  Post Fiat Task Node — Signal Consumer Test Suite")
    print(f"{'═'*64}")

    test_schema_validation_pass()
    test_schema_validation_fail()
    test_deduplication()
    test_yield_critical_routing()
    test_yield_warning_routing()
    test_validator_critical_routing()
    test_unl_consensus_risk()
    test_task_payload_state_sync()
    test_full_batch_end_to_end()
    test_malformed_json_string()

    print(f"\n{'═'*64}")
    print(f"  Results: {_PASS} passed  |  {_FAIL} failed")
    print(f"{'═'*64}\n")
    sys.exit(0 if _FAIL == 0 else 1)
