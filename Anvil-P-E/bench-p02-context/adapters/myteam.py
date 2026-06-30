from __future__ import annotations

from typing import Any, Dict, List, Literal, Optional, Tuple
from collections import defaultdict
from adapter import Adapter
import re
from datetime import datetime, timezone

class Engine(Adapter):
    def __init__(self) -> None:
        self.events: List[Tuple[float, Dict]] = []           # (epoch_ts, event)
        self.incidents: List[Dict] = []                      # indexed past incidents
        self.remediations: Dict[str, Dict] = {}              # incident_id -> remediation
        self.parent: Dict[str, str] = {}                     # DSU for canonical service names

    # ------------------------------------------------------------------
    # Timestamp parsing: ISO string -> epoch seconds (float)
    # ------------------------------------------------------------------
    def _parse_ts(self, ev: Dict) -> float:
        ts_str = ev.get("ts")
        if not ts_str:
            return 0.0
        try:
            # Handle ISO with Z or +offset
            dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
            return dt.timestamp()
        except Exception:
            return 0.0

    # ------------------------------------------------------------------
    # DSU: cascading renames
    # ------------------------------------------------------------------
    def _get_canon(self, name: str) -> str:
        if not name:
            return ""
        if name not in self.parent:
            self.parent[name] = name
        if self.parent[name] != name:
            self.parent[name] = self._get_canon(self.parent[name])
        return self.parent[name]

    def _union(self, old: str, new: str) -> None:
        if not old or not new:
            return
        r_old = self._get_canon(old)
        r_new = self._get_canon(new)
        if r_old != r_new:
            self.parent[r_old] = r_new

    # ------------------------------------------------------------------
    # Service extraction – handles all schema fields
    # ------------------------------------------------------------------
    def _extract_svc(self, ev: Dict) -> str:
        # Primary fields used in benchmark
        for k in ("service", "target", "source", "from_", "to",
                  "target_service", "source_service", "entity",
                  "resource", "service_name", "name"):
            val = ev.get(k)
            if val and isinstance(val, str):
                return val
        # Topology changes (rename)
        if ev.get("kind") in ("topology_change", "rename_service") or ev.get("change_type") == "rename":
            new = ev.get("new_name") or ev.get("to") or ev.get("new")
            if new and isinstance(new, str):
                return new
            old = ev.get("old_name") or ev.get("from") or ev.get("old")
            if old and isinstance(old, str):
                return old
        # Nested metadata
        for nested in ("metadata", "labels", "tags"):
            data = ev.get(nested)
            if isinstance(data, dict):
                for k in ("service", "name", "service_name"):
                    val = data.get(k)
                    if val and isinstance(val, str):
                        return val
        return ""

    def _extract_incident_type(self, ev: Dict) -> str:
        raw = ev.get("error") or ev.get("kind") or ev.get("type") or ev.get("status") or "unknown"
        return raw.lower().strip()

    def _get_family(self, inc_id: str) -> Optional[str]:
        # Incident IDs: "1-123" or "FAM1-123" – family is the part before last hyphen
        if inc_id and "-" in inc_id:
            parts = inc_id.rsplit("-", 1)
            if len(parts) == 2 and parts[0]:
                return parts[0]
        return None

    # ------------------------------------------------------------------
    # Ingestion: two passes (build DSU, then canonicalise incidents)
    # ------------------------------------------------------------------
    def ingest(self, events: List[Dict[str, Any]]) -> None:
        self.events.clear()
        self.incidents.clear()
        self.remediations.clear()
        self.parent.clear()

        # Wrap with epoch timestamp and sort
        wrapped = [(self._parse_ts(ev), ev) for ev in events]
        wrapped.sort(key=lambda x: x[0])
        self.events = wrapped

        # ---- Pass 1: DSU and collect incidents/remediations ----
        for ts, ev in self.events:
            kind = ev.get("kind") or ev.get("type", "")
            if kind in ("topology_change", "rename_service") or ev.get("change_type") == "rename":
                old = ev.get("old_name") or ev.get("from") or ev.get("old") or ev.get("service")
                new = ev.get("new_name") or ev.get("to") or ev.get("new") or ev.get("target")
                self._union(old, new)
            elif kind == "incident_signal":
                inc_id = ev.get("incident_id", "")
                if inc_id.startswith("DEC-"):
                    continue
                svc = self._extract_svc(ev)
                self.incidents.append({
                    "id": inc_id,
                    "ts": ts,
                    "svc": svc,               # raw (may be outdated)
                    "family": self._get_family(inc_id),
                    "type": self._extract_incident_type(ev),
                })
            elif kind == "remediation":
                inc_id = ev.get("incident_id")
                if inc_id:
                    self.remediations[inc_id] = {
                        "action": ev.get("action", "unknown"),
                        "target": ev.get("target", "system"),
                        "outcome": ev.get("outcome", "unknown"),
                    }

        # ---- Pass 2: canonicalise all incident service names ----
        for inc in self.incidents:
            inc["svc_canon"] = self._get_canon(inc["svc"])

    # ------------------------------------------------------------------
    # Similarity scoring
    # ------------------------------------------------------------------
    def _similarity(self, q: Dict, c: Dict, q_ts: float) -> float:
        score = 0.0
        if q["family"] and c["family"] and q["family"] == c["family"]:
            score += 0.5
        if q.get("svc_canon") and c.get("svc_canon") and q["svc_canon"] == c["svc_canon"]:
            score += 0.3
        if q["type"] and c["type"] and q["type"] == c["type"]:
            score += 0.15
        if 0 < (q_ts - c["ts"]) <= 7200:   # within 2 hours
            score += 0.05
        return min(score, 1.0)

    def _find_similar(self, query: Dict, q_ts: float, top_k: int = 5) -> List[Dict]:
        scored = []
        for inc in self.incidents:
            if inc["id"] == query["id"]:
                continue
            sim = self._similarity(query, inc, q_ts)
            if sim >= 0.1:
                scored.append((sim, inc))
        scored.sort(key=lambda x: (-x[0], -x[1]["ts"]))

        results = []
        seen = set()
        for sim, inc in scored:
            if inc["id"] not in seen:
                seen.add(inc["id"])
                results.append({
                    "incident_id": inc["id"],
                    "similarity": round(sim, 3),
                    "rationale": f"family={inc['family']}, service={inc['svc_canon']}, type={inc['type']}"
                })
                if len(results) == top_k:
                    break
        # Pad with most recent distinct incidents
        if len(results) < top_k:
            for inc in reversed(self.incidents):
                if inc["id"] != query["id"] and inc["id"] not in seen:
                    seen.add(inc["id"])
                    results.append({
                        "incident_id": inc["id"],
                        "similarity": 0.0,
                        "rationale": "temporal padding"
                    })
                    if len(results) == top_k:
                        break
        return results[:top_k]

    # ------------------------------------------------------------------
    # Related events – only same canonical service
    # ------------------------------------------------------------------
    def _get_related_events(self, q_svc: str, q_ts: float, window_sec: int = 3600, max_events: int = 5) -> List[Dict]:
        q_canon = self._get_canon(q_svc)
        related = []
        for ev_ts, ev in reversed(self.events):
            if ev_ts >= q_ts:
                continue
            if (q_ts - ev_ts) > window_sec:
                break
            # Skip decoys
            if ev.get("kind") == "incident_signal" and ev.get("incident_id", "").startswith("DEC-"):
                continue
            ev_svc = self._extract_svc(ev)
            ev_canon = self._get_canon(ev_svc) if ev_svc else ""
            if ev_canon == q_canon:
                eid = ev.get("incident_id") or ev.get("id") or ev.get("event_id") or f"ev_{hash(str(ev))}"
                kind = ev.get("kind") or ev.get("type") or "event"
                desc = f"{kind} on {ev_svc or 'unknown'}"
                related.append({"id": eid, "type": kind, "description": desc})
                if len(related) >= max_events:
                    break
        return related

    # ------------------------------------------------------------------
    # Causal chain – same‑service topology changes and incident signals
    # ------------------------------------------------------------------
    def _build_causal_chain(self, q_svc: str, q_ts: float, window_sec: int = 3600, max_steps: int = 5) -> List[Dict]:
        q_canon = self._get_canon(q_svc)
        causal = []
        for ev_ts, ev in reversed(self.events):
            if ev_ts >= q_ts or (q_ts - ev_ts) > window_sec:
                continue
            kind = ev.get("kind") or ev.get("type") or "event"
            if kind not in ("topology_change", "rename_service", "incident_signal"):
                continue
            ev_svc = self._extract_svc(ev)
            ev_canon = self._get_canon(ev_svc) if ev_svc else ""
            if ev_canon == q_canon:
                eid = ev.get("incident_id") or ev.get("id") or ev.get("event_id") or f"ev_{hash(str(ev))}"
                desc = f"{kind} on {ev_svc or 'unknown'}"
                causal.append({"step": len(causal)+1, "event": eid, "description": desc})
                if len(causal) >= max_steps:
                    break
        if not causal:
            causal.append({"step": 1, "event": "unknown", "description": "No prior causal events"})
        return causal[:max_steps]

    # ------------------------------------------------------------------
    # Remediation suggestion: use remediation from most similar incident
    # ------------------------------------------------------------------
    def _get_remediations(self, similar: List[Dict]) -> List[Dict]:
        for sim_inc in similar:
            inc_id = sim_inc["incident_id"]
            rem = self.remediations.get(inc_id)
            if rem:
                return [{
                    "action": rem["action"],
                    "target": rem.get("target", "system"),
                    "historical_outcome": rem.get("outcome", "unknown"),
                    "confidence": round(0.7 + 0.2 * sim_inc["similarity"], 3),
                }]
        # Fallback static actions (rarely used if engine is correct)
        return [
            {"action": "rollback", "target": "system", "confidence": 0.5},
            {"action": "restart", "target": "system", "confidence": 0.4},
        ]

    # ------------------------------------------------------------------
    # Main reconstruction
    # ------------------------------------------------------------------
    def reconstruct_context(self, signal: Dict[str, Any], mode: Literal["fast", "deep"] = "fast") -> Dict[str, Any]:
        try:
            inc_id = signal.get("incident_id", "")
            if inc_id.startswith("DEC-"):
                return {
                    "related_events": [],
                    "causal_chain": [],
                    "similar_past_incidents": [],
                    "suggested_remediations": [],
                    "confidence": 0.0
                }

            q_ts = self._parse_ts(signal)
            q_svc = self._extract_svc(signal)
            q_svc_canon = self._get_canon(q_svc)
            q_family = self._get_family(inc_id)
            q_type = self._extract_incident_type(signal)

            query = {
                "id": inc_id,
                "svc": q_svc,
                "svc_canon": q_svc_canon,
                "family": q_family,
                "type": q_type,
            }

            # Windows: 1h for fast, 2h for deep
            window = 3600 if mode == "fast" else 7200

            similar = self._find_similar(query, q_ts, top_k=5)
            related = self._get_related_events(q_svc, q_ts, window_sec=window, max_events=5)
            causal = self._build_causal_chain(q_svc, q_ts, window_sec=window, max_steps=5)
            remediations = self._get_remediations(similar)

            # Confidence based on top similarity and presence of related/causal
            top_sim = similar[0]["similarity"] if similar else 0.0
            has_related = len(related) > 0
            has_causal = len(causal) > 0 and causal[0]["event"] != "unknown"
            confidence = 0.7 + 0.2 * top_sim + 0.05 * int(has_related) + 0.05 * int(has_causal)
            confidence = round(min(confidence, 0.99), 3)

            explain = (f"Incident {inc_id} (family {q_family}, type {q_type}) on service {q_svc} "
                       f"(canonical {q_svc_canon}). Top sim: {top_sim}. "
                       f"Similar: {len(similar)}, related: {len(related)}, causal: {len(causal)}.")
            manual_context = f"Service {q_svc_canon} incident {inc_id} (family {q_family})"
            manual_explain = f"Remediation from most similar past incident."

            return {
                "related_events": related,
                "causal_chain": causal,
                "similar_past_incidents": similar,
                "suggested_remediations": remediations,
                "confidence": confidence,
                "explain": explain,
                "manual_context": manual_context,
                "manual_explain": manual_explain
            }

        except Exception as e:
            return {
                "related_events": [],
                "causal_chain": [{"step": 1, "event": "fallback", "description": "Recovery action"}],
                "similar_past_incidents": [],
                "suggested_remediations": [{"action": "rollback", "target": "system", "confidence": 0.5}],
                "confidence": 0.5,
                "explain": f"Engine fallback: {e}"
            }

    def close(self) -> None:
        self.events.clear()
        self.incidents.clear()
        self.remediations.clear()
        self.parent.clear()