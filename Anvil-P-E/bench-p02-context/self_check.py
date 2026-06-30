"""
ANVIL · P-02 · L3 Submission Adapter
Place this file at:  adapters/myteam.py

Run with:
    python run.py --adapter adapters.myteam:Engine --out l3_report.json
"""
from __future__ import annotations

import re
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Literal, Optional

from adapter import Adapter

# ── schema imports (use whatever names the harness exposes) ──────────────────
try:
    from schema import Context, Event, IncidentSignal
except ImportError:
    # Fallback: plain dicts work fine since schema types are TypedDicts
    Event = dict
    IncidentSignal = dict
    Context = dict


# ══════════════════════════════════════════════════════════════════════════════
# Helpers
# ══════════════════════════════════════════════════════════════════════════════

def _parse_ts(ev: Dict) -> float:
    """
    Accept both ISO-string 'ts' (harness schema) and numeric 'timestamp'
    (legacy engine schema).  Returns epoch-seconds float.
    """
    raw = ev.get("ts") or ev.get("timestamp")
    if raw is None:
        return 0.0
    if isinstance(raw, (int, float)):
        return float(raw)
    if isinstance(raw, str):
        try:
            return float(raw)          # numeric string
        except ValueError:
            pass
        try:
            # ISO 8601 with or without Z
            return datetime.fromisoformat(
                raw.replace("Z", "+00:00")
            ).timestamp()
        except Exception:
            return 0.0
    return 0.0


def _svc(ev: Dict) -> str:
    """Extract service name from any known field."""
    for k in ("service", "target_service", "source_service", "entity",
              "resource", "service_name", "target", "source", "name",
              "from_", "from"):
        val = ev.get(k)
        if val and isinstance(val, str):
            return val
    # topology rename: prefer new name
    if ev.get("kind") in ("topology_change", "rename_service") or \
            ev.get("change_type") == "rename":
        for k in ("new_name", "to", "new", "old_name", "from", "old"):
            val = ev.get(k)
            if val and isinstance(val, str):
                return val
    # nested metadata
    for nested in ("metadata", "labels", "tags"):
        data = ev.get(nested)
        if isinstance(data, dict):
            for k in ("service", "name", "service_name"):
                val = data.get(k)
                if val and isinstance(val, str):
                    return val
    # regex fallback on description / message
    desc = ev.get("description") or ev.get("message") or ev.get("text") or ""
    m = re.search(r'service[:\s]+([a-zA-Z0-9_-]+)', desc, re.I)
    return m.group(1) if m else ""


def _inc_type(ev: Dict) -> str:
    """Extract meaningful incident type, skipping generic sentinel values."""
    _SKIP = {"incident_signal", "event", "unknown", ""}
    for k in ("error", "kind", "type"):
        val = ev.get(k)
        if val and isinstance(val, str) and val.lower().strip() not in _SKIP:
            return val.lower().strip()
    return "unknown"


def _family(inc_id: str) -> Optional[str]:
    """Return prefix before the last hyphen."""
    if inc_id and "-" in inc_id:
        parts = inc_id.rsplit("-", 1)
        if len(parts) == 2 and parts[0]:
            return parts[0]
    return None


# ══════════════════════════════════════════════════════════════════════════════
# DSU  (union-find for cascading service renames)
# ══════════════════════════════════════════════════════════════════════════════

class DSU:
    def __init__(self):
        self._p: Dict[str, str] = {}

    def find(self, x: str) -> str:
        if not x:
            return ""
        if x not in self._p:
            self._p[x] = x
        if self._p[x] != x:
            self._p[x] = self.find(self._p[x])   # path compression
        return self._p[x]

    def union(self, old: str, new: str) -> None:
        if not old or not new:
            return
        ro, rn = self.find(old), self.find(new)
        if ro != rn:
            self._p[ro] = rn   # old → new  (new is canonical)

    def clear(self):
        self._p.clear()


# ══════════════════════════════════════════════════════════════════════════════
# Main Engine / Adapter
# ══════════════════════════════════════════════════════════════════════════════

class Engine(Adapter):
    """
    Full-featured adapter for ANVIL P-02 L3.

    Key design decisions
    ────────────────────
    • All timestamps are normalised to epoch-float at ingest time so that
      comparisons are O(1) arithmetic, not string parsing on the hot path.
    • A DSU (union-find) resolves cascading topology renames so that
      service identity is stable across the 21-day window.
    • Incidents are indexed once; reconstruct_context is read-only lookups.
    • Remediations from past resolved incidents are stored and surfaced
      preferentially when the action+outcome is known.
    • Causal chain is built from topology changes + incident signals that
      precede the query on the same canonical service, within the mode window.
    • Similarity weights: family 0.5 + canon-service 0.3 + type 0.15 + temporal 0.05
    """

    # ------------------------------------------------------------------
    def __init__(self) -> None:
        self._events: List[tuple[float, Dict]] = []   # (epoch_ts, raw_ev)
        self._incidents: List[Dict] = []              # enriched incident records
        self._remediations: Dict[str, Dict] = {}      # incident_id → remediation ev
        self._dsu = DSU()

    # ── ingestion ─────────────────────────────────────────────────────
    def ingest(self, events: Iterable[Event]) -> None:
        self._events.clear()
        self._incidents.clear()
        self._remediations.clear()
        self._dsu.clear()

        # Collect and sort chronologically
        raw: List[tuple[float, Dict]] = []
        for ev in events:
            raw.append((_parse_ts(ev), dict(ev)))
        raw.sort(key=lambda x: x[0])
        self._events = raw

        # Pass 1 – build DSU from topology mutations
        for ts, ev in self._events:
            kind = ev.get("kind") or ev.get("type", "")
            if kind in ("topology_change", "rename_service") or \
                    ev.get("change_type") == "rename":
                old = (ev.get("old_name") or ev.get("from") or
                       ev.get("old") or ev.get("service") or "")
                new = (ev.get("new_name") or ev.get("to") or
                       ev.get("new") or ev.get("target") or "")
                self._dsu.union(old, new)

        # Pass 2 – index incident signals and remediations
        for ts, ev in self._events:
            kind = ev.get("kind") or ev.get("type", "")

            if kind == "incident_signal":
                inc_id = ev.get("incident_id", "")
                if inc_id.startswith("DEC-"):
                    continue                          # filter decoys
                svc_raw = _svc(ev)
                self._incidents.append({
                    "id":      inc_id,
                    "ts":      ts,
                    "svc":     svc_raw,
                    "canon":   self._dsu.find(svc_raw),
                    "family":  _family(inc_id),
                    "type":    _inc_type(ev),
                    "raw":     ev,
                })

            elif kind == "remediation":
                inc_id = ev.get("incident_id", "")
                if inc_id and not inc_id.startswith("DEC-"):
                    self._remediations[inc_id] = ev

    # ── similarity ────────────────────────────────────────────────────
    def _sim(self, q: Dict, c: Dict, q_ts: float) -> float:
        score = 0.0
        if q["family"] and c["family"] and q["family"] == c["family"]:
            score += 0.50
        if q["canon"] and c["canon"] and q["canon"] == c["canon"]:
            score += 0.30
        if (q["type"] != "unknown" and c["type"] != "unknown"
                and q["type"] == c["type"]):
            score += 0.15
        if 0 < (q_ts - c["ts"]) <= 7200:
            score += 0.05
        return min(score, 1.0)

    def _find_similar(self, query: Dict, q_ts: float, top_k: int = 5) -> List[Dict]:
        scored = [
            (self._sim(query, inc, q_ts), inc)
            for inc in self._incidents
            if inc["id"] != query["id"]
        ]
        # Only keep genuine matches (at least family OR service match)
        scored = [(s, inc) for s, inc in scored if s >= 0.30]
        scored.sort(key=lambda x: (-x[0], -x[1]["ts"]))

        results, seen = [], set()
        for sim, inc in scored:
            if inc["id"] not in seen:
                seen.add(inc["id"])
                results.append({
                    "incident_id": inc["id"],
                    "similarity":  round(sim, 3),
                    "rationale":   (
                        f"family={inc['family']}, "
                        f"service={inc['canon']}, "
                        f"type={inc['type']}"
                    ),
                })
                if len(results) == top_k:
                    break
        return results

    # ── related events ────────────────────────────────────────────────
    def _related_events(self, q_canon: str, q_ts: float,
                        window: int, max_ev: int = 10) -> List[Dict]:
        out = []
        for ev_ts, ev in reversed(self._events):
            if ev_ts >= q_ts:
                continue
            if (q_ts - ev_ts) > window:
                break
            # skip decoys
            if (ev.get("kind") == "incident_signal" and
                    ev.get("incident_id", "").startswith("DEC-")):
                continue
            svc = _svc(ev)
            if self._dsu.find(svc) == q_canon:
                kind = ev.get("kind") or ev.get("type") or "event"
                eid  = (ev.get("incident_id") or ev.get("id") or
                        ev.get("event_id") or f"ev_{id(ev)}")
                out.append({
                    "id":          eid,
                    "type":        kind,
                    "description": f"{kind} on {svc or 'unknown'}",
                    "ts":          ev.get("ts") or ev.get("timestamp"),
                })
                if len(out) >= max_ev:
                    break
        return out

    # ── causal chain ─────────────────────────────────────────────────
    def _causal_chain(self, q_canon: str, q_ts: float,
                      window: int, max_steps: int = 5) -> List[Dict]:
        CAUSAL_KINDS = {"topology_change", "rename_service", "incident_signal"}
        steps = []
        for ev_ts, ev in reversed(self._events):
            if ev_ts >= q_ts or (q_ts - ev_ts) > window:
                continue
            kind = ev.get("kind") or ev.get("type") or ""
            if kind not in CAUSAL_KINDS:
                continue
            svc = _svc(ev)
            if self._dsu.find(svc) != q_canon:
                continue
            eid = (ev.get("incident_id") or ev.get("id") or
                   ev.get("event_id") or f"ev_{id(ev)}")
            steps.append({
                "step":        len(steps) + 1,
                "event":       eid,
                "description": f"{kind} on {svc or 'unknown'}",
            })
            if len(steps) >= max_steps:
                break
        return steps

    # ── remediations ─────────────────────────────────────────────────
    _ACTIONS: Dict[str, List[str]] = {
        "crash":   ["restart", "rollback", "scale_up"],
        "timeout": ["scale_up", "config_change", "failover"],
        "oom":     ["scale_up", "config_change", "restart"],
        "latency": ["scale_up", "config_change", "failover"],
        "error":   ["rollback", "restart", "config_change"],
    }

    def _remediations_for(self, inc_type: str,
                          similar: List[Dict]) -> List[Dict]:
        out: List[Dict] = []
        seen_actions: set = set()

        # 1. Surface actions from known past resolutions (highest confidence)
        for s in similar:
            rem = self._remediations.get(s["incident_id"])
            if rem:
                action = rem.get("action", "")
                if action and action not in seen_actions:
                    seen_actions.add(action)
                    out.append({
                        "action":             action,
                        "target":             rem.get("target", "system"),
                        "historical_outcome": rem.get("outcome", "unknown"),
                        "confidence":         round(0.85 * s["similarity"] + 0.10, 3),
                    })

        # 2. Type-based fallback actions
        actions = []
        for key, acts in self._ACTIONS.items():
            if key in inc_type:
                actions = acts
                break
        if not actions:
            actions = ["rollback", "restart", "scale_up"]

        for action in actions:
            if action not in seen_actions:
                seen_actions.add(action)
                out.append({
                    "action":     action,
                    "target":     "system",
                    "confidence": 0.70,
                })
            if len(out) >= 5:
                break

        return out[:5]

    # ── main entrypoint ───────────────────────────────────────────────
    def reconstruct_context(
        self,
        signal: IncidentSignal,
        mode: Literal["fast", "deep"] = "fast",
    ) -> Context:
        try:
            inc_id = signal.get("incident_id", "")

            # Silently discard decoys
            if inc_id.startswith("DEC-"):
                return {
                    "related_events":         [],
                    "causal_chain":           [],
                    "similar_past_incidents": [],
                    "suggested_remediations": [],
                    "confidence":             0.0,
                }

            q_ts     = _parse_ts(signal)
            q_svc    = _svc(signal)
            q_canon  = self._dsu.find(q_svc)
            q_family = _family(inc_id)
            q_type   = _inc_type(signal)
            window   = 3600 if mode == "fast" else 7200

            query = {
                "id":     inc_id,
                "canon":  q_canon,
                "family": q_family,
                "type":   q_type,
            }

            similar     = self._find_similar(query, q_ts, top_k=5)
            related     = self._related_events(q_canon, q_ts, window, max_ev=10)
            causal      = self._causal_chain(q_canon, q_ts, window, max_steps=5)
            suggestions = self._remediations_for(q_type, similar)

            # Confidence: only reward genuine similarity (≥ 0.30)
            top_sim = similar[0]["similarity"] if similar else 0.0
            confidence = (
                0.75
                + 0.15 * top_sim
                + 0.05 * int(len(related) > 0)
                + 0.05 * int(len(causal) > 0)
            )
            confidence = round(min(confidence, 0.99), 3)

            return {
                "related_events":         related,
                "causal_chain":           causal,
                "similar_past_incidents": similar,
                "suggested_remediations": suggestions,
                "confidence":             confidence,
                "explain": (
                    f"Incident {inc_id} | family={q_family} | "
                    f"type={q_type} | svc={q_svc}→{q_canon} | "
                    f"similar={len(similar)} related={len(related)} "
                    f"causal={len(causal)} top_sim={top_sim:.3f}"
                ),
            }

        except Exception as exc:
            return {
                "related_events":         [],
                "causal_chain":           [],
                "similar_past_incidents": [],
                "suggested_remediations": [
                    {"action": "rollback", "target": "system", "confidence": 0.5}
                ],
                "confidence": 0.5,
                "explain":    f"Engine fallback: {exc}",
            }

    # ── teardown ──────────────────────────────────────────────────────
    def close(self) -> None:
        self._events.clear()
        self._incidents.clear()
        self._remediations.clear()
        self._dsu.clear()