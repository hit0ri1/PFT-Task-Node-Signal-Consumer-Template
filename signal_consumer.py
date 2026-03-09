"""
signal_consumer.py
──────────────────
Post Fiat Task Node — Signal Consumer

Ingests, validates, and routes JSON signals emitted by off-chain sensors
(Yield Sentinel → pf-signal-v1, Validator Health Dashboard →
pf-validator-signal-v1) to simulate on-chain coordination until the live
SDK ships.

Architecture:
    Signals arrive via file-tail, stdin, or direct injection.
    ↓
    SchemaValidator — rejects malformed payloads before they reach routing.
    ↓
    SignalRouter — dispatches to a registered handler per signal family.
    ↓
    Handlers — mutate MockNodeState and emit TaskPayload records.
    ↓
    StateStore — append-only in-memory ledger; JSONL file for persistence.

Every outbound call to the Post Fiat network is an INTEGRATION STUB.
Search that string to find the four replacement points.

Run modes:
    python signal_consumer.py                   # process built-in fixtures
    python signal_consumer.py --watch FILE      # tail a live .jsonl feed
    python signal_consumer.py --stdin           # read newline-delimited JSON from stdin
    python signal_consumer.py --emit-state      # print final node state and exit

Zero third-party dependencies (pure stdlib).
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
import uuid
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Optional

# ─────────────────────────────────────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)-8s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
log = logging.getLogger("pf.signal_consumer")


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 1 — JSON SCHEMA DEFINITIONS
#
# Schemas are expressed as plain dicts (no jsonschema library required).
# _validate() performs structural checks: required keys, type coercion guards,
# and allowed-value sets for enum fields.  Extensible by adding entries to
# _SCHEMAS without touching validation logic.
# ─────────────────────────────────────────────────────────────────────────────

# Fields every signal must carry regardless of family
_COMMON_REQUIRED = {
    "signal_id", "schema_version", "signal_type",
    "severity", "timestamp",
}

# Per-schema additional required fields
_SCHEMAS: dict[str, dict] = {

    # ── Yield Sentinel (pf-signal-v1) ─────────────────────────────────────────
    "pf-signal-v1": {
        "required": _COMMON_REQUIRED | {
            "protocol", "pool_id", "metric_name",
            "current_value", "threshold_value",
            "baseline_value", "drift_pct",
            "position_usd", "recommended_action",
        },
        "enum_fields": {
            "signal_type": {
                "APY_DRIFT", "TVL_DECLINE", "UTILIZATION_SPIKE",
                "MATURITY_COUNTDOWN", "POSITION_DRIFT", "LIQUIDITY_DROP",
            },
            "severity": {"INFO", "WARNING", "CRITICAL"},
        },
        "numeric_fields": {
            "current_value", "threshold_value",
            "baseline_value", "drift_pct", "position_usd",
        },
    },

    # ── Validator Health Dashboard (pf-validator-signal-v1) ───────────────────
    "pf-validator-signal-v1": {
        "required": _COMMON_REQUIRED | {
            "node_id", "moniker", "metric_name",
            "current_value", "threshold_value",
            "drift_pct", "recommended_action",
            "unl_health_summary",
        },
        "enum_fields": {
            "signal_type": {
                "UPTIME_DROP", "HIGH_LATENCY", "MISSED_BLOCKS",
                "LOW_PARTICIPATION", "NODE_JAILED", "SYNC_LAG",
                "PEER_ISOLATION", "UNL_CONSENSUS_RISK",
            },
            "severity": {"INFO", "WARNING", "CRITICAL"},
        },
        "numeric_fields": {
            "current_value", "threshold_value", "drift_pct",
        },
    },

    # ── Hive Mind task payload (pf-task-v1) — consumed for state sync ─────────
    "pf-task-v1": {
        "required": _COMMON_REQUIRED | {
            "task_id", "task_type", "priority",
            "validator_id", "source_signal_id",
            "protocol", "confidence", "rationale",
        },
        "enum_fields": {
            "task_type": {
                "REBALANCE_TASK", "VOTE_PROPOSAL",
                "ALERT_DISPATCH", "MONITOR_LOG",
            },
            "priority": {"URGENT", "HIGH", "NORMAL", "LOW"},
            "severity": {"INFO", "WARNING", "CRITICAL", "UNSPECIFIED"},
        },
        "numeric_fields": {"confidence", "position_usd"},
    },
}


class ValidationError(ValueError):
    """Raised when an inbound payload fails schema validation."""


def _validate(raw: dict) -> dict:
    """
    Validates a raw signal dict against its declared schema_version.
    Returns the same dict (possibly with coerced numerics) on success.
    Raises ValidationError with a descriptive message on failure.
    """
    schema_version = raw.get("schema_version", "")
    schema = _SCHEMAS.get(schema_version)

    if schema is None:
        raise ValidationError(
            f"Unknown schema_version {schema_version!r}. "
            f"Known: {sorted(_SCHEMAS)}"
        )

    # Required field check
    missing = schema["required"] - raw.keys()
    if missing:
        raise ValidationError(
            f"[{schema_version}] Missing required fields: {sorted(missing)}"
        )

    # Enum value check
    for field_name, allowed in schema.get("enum_fields", {}).items():
        val = raw.get(field_name)
        if val is not None and val not in allowed:
            raise ValidationError(
                f"[{schema_version}] Field {field_name!r} value {val!r} "
                f"not in allowed set {sorted(allowed)}"
            )

    # Numeric field coercion guard
    for field_name in schema.get("numeric_fields", set()):
        val = raw.get(field_name)
        if val is not None:
            try:
                raw[field_name] = float(val)
            except (TypeError, ValueError):
                raise ValidationError(
                    f"[{schema_version}] Field {field_name!r} must be numeric, "
                    f"got {val!r}"
                )

    return raw


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 2 — MOCK NODE STATE
#
# Represents the consumer's in-memory view of the Post Fiat task node.
# In production this would be replaced by on-chain state reads via the SDK.
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class PositionState:
    """Current view of one yield position."""
    protocol:           str
    pool_id:            str
    position_usd:       float
    last_signal_type:   str
    last_severity:      str
    action_taken:       str
    updated_at:         str = field(default_factory=_utcnow)


@dataclass
class ValidatorNodeState:
    """Current view of one UNL validator node."""
    node_id:          str
    moniker:          str
    last_signal_type: str
    last_severity:    str
    is_flagged:       bool
    flag_reason:      str
    updated_at:       str = field(default_factory=_utcnow)


@dataclass
class MockNodeState:
    """
    Aggregate node state maintained by the consumer.
    Mutated by routing handlers; serialised to JSON for inspection.
    """
    positions:  dict[str, PositionState]       = field(default_factory=dict)
    validators: dict[str, ValidatorNodeState]  = field(default_factory=dict)
    task_log:   list[dict]                     = field(default_factory=list)
    signal_counts: dict[str, int]              = field(default_factory=dict)
    consensus_at_risk: bool                    = False
    last_updated: str                          = field(default_factory=_utcnow)

    def to_dict(self) -> dict:
        return {
            "last_updated":       self.last_updated,
            "consensus_at_risk":  self.consensus_at_risk,
            "signal_counts":      self.signal_counts,
            "positions":          {k: asdict(v) for k, v in self.positions.items()},
            "validators":         {k: asdict(v) for k, v in self.validators.items()},
            "task_log_count":     len(self.task_log),
            "recent_tasks":       self.task_log[-5:],
        }

    def to_json(self, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), indent=indent)


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 3 — ROUTING ENGINE
#
# Handlers are pure functions: (signal: dict, state: MockNodeState) → TaskRecord
# The router dispatches on (schema_version, signal_type).
# Registering a new handler = one call to router.register().
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class TaskRecord:
    """
    Outcome record written to state.task_log and optionally dispatched
    to the Post Fiat task network (INTEGRATION STUB).
    """
    task_id:           str
    source_signal_id:  str
    schema_version:    str
    signal_type:       str
    severity:          str
    action:            str           # what the handler decided to do
    target:            str           # protocol/node/aggregate
    outcome_summary:   str
    simulated:         bool = True   # False once SDK is live
    created_at:        str = field(default_factory=_utcnow)

    def to_dict(self) -> dict:
        return asdict(self)


HandlerFn = Callable[[dict, MockNodeState], TaskRecord]


class SignalRouter:
    """
    Dispatches validated signals to registered handlers.

    Lookup key: (schema_version, signal_type)
    Fallback:   (schema_version, "*")  — schema-level catch-all
    Final:      ("*", "*")             — global catch-all
    """

    def __init__(self):
        self._handlers: dict[tuple[str, str], HandlerFn] = {}

    def register(
        self,
        schema_version: str,
        signal_type:    str,
        handler:        HandlerFn,
    ) -> None:
        key = (schema_version, signal_type)
        self._handlers[key] = handler
        log.debug("Registered handler for %s / %s", schema_version, signal_type)

    def route(self, signal: dict, state: MockNodeState) -> TaskRecord:
        sv  = signal.get("schema_version", "")
        st  = signal.get("signal_type",    "")
        sev = signal.get("severity",       "")

        # Increment signal counter
        counter_key = f"{sv}/{st}/{sev}"
        state.signal_counts[counter_key] = state.signal_counts.get(counter_key, 0) + 1
        state.last_updated = _utcnow()

        handler = (
            self._handlers.get((sv, st))
            or self._handlers.get((sv, "*"))
            or self._handlers.get(("*", "*"))
        )

        if handler is None:
            log.warning("No handler for (%s, %s) — dropping signal", sv, st)
            return _noop_task(signal, "no_handler_registered")

        try:
            task = handler(signal, state)
            state.task_log.append(task.to_dict())
            return task
        except Exception as exc:
            log.error("Handler error for (%s, %s): %s", sv, st, exc, exc_info=True)
            return _noop_task(signal, f"handler_error: {exc}")


def _make_task(
    signal:  dict,
    action:  str,
    target:  str,
    summary: str,
) -> TaskRecord:
    return TaskRecord(
        task_id          = str(uuid.uuid4()),
        source_signal_id = signal.get("signal_id", "unknown"),
        schema_version   = signal.get("schema_version", ""),
        signal_type      = signal.get("signal_type", ""),
        severity         = signal.get("severity", ""),
        action           = action,
        target           = target,
        outcome_summary  = summary,
    )


def _noop_task(signal: dict, reason: str) -> TaskRecord:
    return _make_task(signal, "NOOP", "none", reason)


# ─────────────────────────────────────────────────────────────────────────────
# HANDLER IMPLEMENTATIONS
# ─────────────────────────────────────────────────────────────────────────────

# ── pf-signal-v1 handlers ────────────────────────────────────────────────────

def _handle_yield_critical(signal: dict, state: MockNodeState) -> TaskRecord:
    """
    CRITICAL yield signal → simulate submitting a rebalance task.

    [INTEGRATION STUB] Replace task submission block with:
        from postfiat_sdk import TaskClient
        client = TaskClient(node_url=os.getenv("PF_NODE_URL"))
        client.submit_rebalance(signal_id=signal["signal_id"], ...)
    """
    protocol = signal["protocol"]
    pool_id  = signal["pool_id"]
    key      = f"{protocol}:{pool_id}"

    action = _decide_yield_action(signal["signal_type"])

    state.positions[key] = PositionState(
        protocol         = protocol,
        pool_id          = pool_id,
        position_usd     = signal["position_usd"],
        last_signal_type = signal["signal_type"],
        last_severity    = signal["severity"],
        action_taken     = action,
    )

    log.info("[STUB] REBALANCE_TASK → %s | %s | action=%s | $%.0f",
             protocol, signal["signal_type"], action, signal["position_usd"])

    return _make_task(
        signal,
        action  = action,
        target  = key,
        summary = (
            f"CRITICAL {signal['signal_type']} on {protocol}. "
            f"Simulated {action}. "
            f"[STUB: would POST to PF_TASK_ENDPOINT]"
        ),
    )


def _handle_yield_warning(signal: dict, state: MockNodeState) -> TaskRecord:
    """WARNING yield signal → update state, no automated action."""
    protocol = signal["protocol"]
    pool_id  = signal["pool_id"]
    key      = f"{protocol}:{pool_id}"

    state.positions[key] = PositionState(
        protocol         = protocol,
        pool_id          = pool_id,
        position_usd     = signal["position_usd"],
        last_signal_type = signal["signal_type"],
        last_severity    = "WARNING",
        action_taken     = "MONITOR",
    )

    log.info("[WARN] %s / %s → state updated, no action taken",
             protocol, signal["signal_type"])

    return _make_task(
        signal,
        action  = "MONITOR",
        target  = key,
        summary = f"WARNING {signal['signal_type']} on {protocol}. State recorded; monitoring.",
    )


def _decide_yield_action(signal_type: str) -> str:
    return {
        "UTILIZATION_SPIKE":  "STAGE_EXIT",
        "MATURITY_COUNTDOWN": "INITIATE_ROLLOVER",
        "LIQUIDITY_DROP":     "HALT_DEPOSITS",
        "APY_DRIFT":          "QUEUE_REBALANCE_VOTE",
        "TVL_DECLINE":        "QUEUE_REBALANCE_VOTE",
        "POSITION_DRIFT":     "RECONCILE_POSITION",
    }.get(signal_type, "ALERT_OPS")


# ── pf-validator-signal-v1 handlers ──────────────────────────────────────────

def _handle_validator_critical(signal: dict, state: MockNodeState) -> TaskRecord:
    """
    CRITICAL validator signal → flag node, check UNL quorum impact.

    [INTEGRATION STUB] Replace governance submission with:
        from postfiat_sdk import GovernanceClient
        client = GovernanceClient(node_url=os.getenv("PF_NODE_URL"))
        client.flag_validator(node_id=signal["node_id"], reason=signal["signal_type"])
    """
    node_id = signal.get("node_id", "unknown")
    moniker = signal.get("moniker", node_id)

    state.validators[node_id] = ValidatorNodeState(
        node_id          = node_id,
        moniker          = moniker,
        last_signal_type = signal["signal_type"],
        last_severity    = "CRITICAL",
        is_flagged       = True,
        flag_reason      = signal["signal_type"],
    )

    # Update UNL consensus risk flag from embedded summary
    summary = signal.get("unl_health_summary", {})
    if isinstance(summary, dict):
        state.consensus_at_risk = bool(summary.get("consensus_at_risk", False))
        if state.consensus_at_risk:
            log.warning("UNL CONSENSUS AT RISK — quorum_pct=%.1f",
                        summary.get("unl_quorum_pct", 0))

    action = _decide_validator_action(signal["signal_type"])
    log.info("[CRIT] %s / %s → flagged | action=%s | consensus_at_risk=%s",
             moniker, signal["signal_type"], action, state.consensus_at_risk)

    return _make_task(
        signal,
        action  = action,
        target  = node_id,
        summary = (
            f"CRITICAL {signal['signal_type']} on {moniker}. "
            f"Node flagged. Action: {action}. "
            f"Consensus at risk: {state.consensus_at_risk}. "
            f"[STUB: would POST to PF_GOVERNANCE_ENDPOINT]"
        ),
    )


def _handle_validator_warning(signal: dict, state: MockNodeState) -> TaskRecord:
    """WARNING validator signal → update state, schedule increased monitoring."""
    node_id = signal.get("node_id", "unknown")
    moniker = signal.get("moniker", node_id)

    existing = state.validators.get(node_id)
    state.validators[node_id] = ValidatorNodeState(
        node_id          = node_id,
        moniker          = moniker,
        last_signal_type = signal["signal_type"],
        last_severity    = "WARNING",
        is_flagged       = existing.is_flagged if existing else False,
        flag_reason      = existing.flag_reason if existing else "",
    )

    log.info("[WARN] %s / %s → monitoring increased", moniker, signal["signal_type"])

    return _make_task(
        signal,
        action  = "INCREASE_MONITORING",
        target  = node_id,
        summary = (
            f"WARNING {signal['signal_type']} on {moniker}. "
            "Monitoring frequency increased. No governance action yet."
        ),
    )


def _handle_unl_consensus_risk(signal: dict, state: MockNodeState) -> TaskRecord:
    """
    UNL_CONSENSUS_RISK → escalate immediately regardless of node.

    [INTEGRATION STUB] In production this would broadcast an emergency
    governance proposal to all connected validator operators.
    """
    state.consensus_at_risk = True
    quorum = signal.get("current_value", 0)
    log.critical("[EMERGENCY] UNL consensus risk — quorum_pct=%.1f", quorum)

    return _make_task(
        signal,
        action  = "EMERGENCY_ESCALATION",
        target  = "UNL_AGGREGATE",
        summary = (
            f"UNL healthy voting power at {quorum:.1f}% — below safety threshold. "
            "Emergency escalation simulated. "
            "[STUB: would broadcast to all operator webhooks + PF_GOVERNANCE_ENDPOINT]"
        ),
    )


def _handle_task_payload(signal: dict, state: MockNodeState) -> TaskRecord:
    """
    pf-task-v1 signals are Hive Mind outputs consumed for state sync.
    Record them without emitting a new task (avoids feedback loops).
    """
    task_type = signal.get("task_type", "UNKNOWN")
    protocol  = signal.get("protocol", "unknown")
    log.info("[TASK SYNC] %s / %s", task_type, protocol)

    key = f"{protocol}:{signal.get('pool_id', 'unknown')}"
    if key in state.positions:
        state.positions[key].action_taken = task_type
        state.positions[key].updated_at   = _utcnow()

    return _make_task(
        signal,
        action  = "STATE_SYNC",
        target  = key,
        summary = f"Hive Mind task {task_type} recorded for state sync. No new task emitted.",
    )


def _decide_validator_action(signal_type: str) -> str:
    return {
        "NODE_JAILED":         "SUBMIT_UNJAIL_PROPOSAL",
        "UNL_CONSENSUS_RISK":  "EMERGENCY_ESCALATION",
        "UPTIME_DROP":         "ALERT_OPERATOR",
        "HIGH_LATENCY":        "ALERT_OPERATOR",
        "MISSED_BLOCKS":       "FLAG_FOR_REVIEW",
        "LOW_PARTICIPATION":   "FLAG_FOR_REVIEW",
        "SYNC_LAG":            "ALERT_OPERATOR",
        "PEER_ISOLATION":      "REQUEST_PEER_BOOTSTRAP",
    }.get(signal_type, "ALERT_OPS")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 4 — CONSUMER CLASS
# ─────────────────────────────────────────────────────────────────────────────

class TaskNodeConsumer:
    """
    Main entry point.  Wires validation → routing → state mutation.

    Instantiate once; call process() or process_batch() repeatedly.
    The router and state are fully injectable for testing.
    """

    def __init__(
        self,
        router: SignalRouter | None = None,
        state:  MockNodeState | None = None,
    ):
        self.state  = state  or MockNodeState()
        self.router = router or _build_default_router()
        self._seen: set[str] = set()   # dedup by signal_id within session
        self._output_log = Path(os.getenv("PF_CONSUMER_LOG", "consumer_tasks.jsonl"))

    def process(self, raw: dict | str) -> Optional[TaskRecord]:
        """
        Parse → validate → deduplicate → route one signal.
        Returns the TaskRecord or None if the signal was rejected/duplicate.
        """
        # Parse
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except json.JSONDecodeError as exc:
                log.warning("JSON parse error — dropping: %s", exc)
                return None

        # Validate
        try:
            raw = _validate(raw)
        except ValidationError as exc:
            log.warning("Validation failed — dropping: %s", exc)
            return None

        # Deduplicate
        sig_id = raw.get("signal_id", "")
        if sig_id and sig_id in self._seen:
            log.debug("Duplicate signal_id %s — skipping", sig_id)
            return None
        if sig_id:
            self._seen.add(sig_id)

        # Route
        task = self.router.route(raw, self.state)

        # Persist
        self._persist(task)
        return task

    def process_batch(self, signals: list[dict | str]) -> list[TaskRecord]:
        results = []
        for s in signals:
            t = self.process(s)
            if t:
                results.append(t)
        return results

    def watch_file(self, path: str, poll_secs: int = 5) -> None:
        """
        Tails a .jsonl file written by the Yield Sentinel or Health Dashboard
        and processes new lines as they appear.
        """
        p = Path(path)
        log.info("Watching %s (poll every %ds)…", p, poll_secs)
        offset = p.stat().st_size if p.exists() else 0
        while True:
            time.sleep(poll_secs)
            if not p.exists():
                continue
            with p.open() as fh:
                fh.seek(offset)
                lines  = fh.readlines()
                offset = fh.tell()
            for line in lines:
                line = line.strip()
                if line:
                    self.process(line)

    def _persist(self, task: TaskRecord) -> None:
        try:
            with self._output_log.open("a") as fh:
                fh.write(json.dumps(task.to_dict()) + "\n")
        except OSError as exc:
            log.warning("Could not write task log: %s", exc)

    # ── INTEGRATION STUB ──────────────────────────────────────────────────────
    def _submit_to_network(self, task: TaskRecord) -> None:
        """
        [INTEGRATION STUB]
        ──────────────────
        Submit a TaskRecord to the Post Fiat task network once the SDK ships.

        Live implementation:
            import urllib.request
            body = json.dumps(task.to_dict()).encode()
            req  = urllib.request.Request(
                os.getenv("PF_TASK_ENDPOINT", ""),
                data    = body,
                headers = {
                    "Content-Type":  "application/json",
                    "Authorization": f"Bearer {os.getenv('PF_AUTH_TOKEN', '')}",
                    "X-PF-Validator": os.getenv("PF_VALIDATOR_ID", ""),
                },
                method  = "POST",
            )
            with urllib.request.urlopen(req, timeout=10) as r:
                log.info("Task accepted: %s  status=%s", task.task_id, r.status)
        """
        log.debug("[STUB] Would submit task %s to PF task network", task.task_id)


# ─────────────────────────────────────────────────────────────────────────────
# DEFAULT ROUTER CONFIGURATION
# ─────────────────────────────────────────────────────────────────────────────

def _build_default_router() -> SignalRouter:
    """Wires all known signal types to their handlers."""
    r = SignalRouter()

    YIELD = "pf-signal-v1"
    VHEALTH = "pf-validator-signal-v1"
    TASK = "pf-task-v1"

    # Yield signals — branch on severity
    for st in ("APY_DRIFT", "TVL_DECLINE", "UTILIZATION_SPIKE",
               "MATURITY_COUNTDOWN", "POSITION_DRIFT", "LIQUIDITY_DROP"):
        r.register(YIELD, st, _severity_splitter(
            critical = _handle_yield_critical,
            warning  = _handle_yield_warning,
            info     = _handle_yield_warning,
        ))

    # Validator signals — UNL risk gets its own handler
    r.register(VHEALTH, "UNL_CONSENSUS_RISK", _handle_unl_consensus_risk)
    for st in ("UPTIME_DROP", "HIGH_LATENCY", "MISSED_BLOCKS", "LOW_PARTICIPATION",
               "NODE_JAILED", "SYNC_LAG", "PEER_ISOLATION"):
        r.register(VHEALTH, st, _severity_splitter(
            critical = _handle_validator_critical,
            warning  = _handle_validator_warning,
            info     = _handle_validator_warning,
        ))

    # Hive Mind task payloads — state sync only
    r.register(TASK, "*", _handle_task_payload)

    # Global catch-all
    r.register("*", "*", lambda sig, st: _noop_task(sig, "unregistered_schema"))

    return r


def _severity_splitter(
    critical: HandlerFn,
    warning:  HandlerFn,
    info:     HandlerFn,
) -> HandlerFn:
    """Returns a handler that branches to critical/warning/info sub-handlers."""
    def _handler(signal: dict, state: MockNodeState) -> TaskRecord:
        sev = signal.get("severity", "INFO")
        if sev == "CRITICAL":
            return critical(signal, state)
        if sev == "WARNING":
            return warning(signal, state)
        return info(signal, state)
    return _handler


# ─────────────────────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    args    = sys.argv[1:]
    arg_set = set(args)

    consumer = TaskNodeConsumer()

    if "--watch" in arg_set:
        idx  = args.index("--watch")
        path = args[idx + 1] if idx + 1 < len(args) else "pf_alerts.jsonl"
        consumer.watch_file(path)
        sys.exit(0)

    if "--stdin" in arg_set:
        log.info("Reading newline-delimited JSON from stdin…")
        for line in sys.stdin:
            line = line.strip()
            if line:
                consumer.process(line)
        sys.exit(0)

    # Default: run test fixtures (imported inline to avoid circular deps)
    from test_consumer import FIXTURE_SIGNALS
    tasks = consumer.process_batch(FIXTURE_SIGNALS)

    if "--emit-state" in arg_set or not tasks:
        print(consumer.state.to_json())
    else:
        print(f"\n{'═'*68}")
        print(f"  {len(tasks)} task record(s) produced")
        print(f"{'═'*68}\n")
        for t in tasks:
            print(json.dumps(t.to_dict(), indent=2))
            print()
        print("\n── Final Node State ──\n")
        print(consumer.state.to_json())
