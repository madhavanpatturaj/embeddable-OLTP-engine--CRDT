# metrics.py
"""Evaluation primitives for P-04 (retrieval accuracy, anisotropy spread)."""
from __future__ import annotations

import numpy as np
from pcam_model import PCAMModel


# --------------------------------------------------------------------------- #
# Direct cosine classification (no dynamics)
# --------------------------------------------------------------------------- #
def direct_classify_accuracy(model: PCAMModel,
                             queries: np.ndarray,
                             truths: np.ndarray) -> float:
    """Accuracy of nearest‑pattern cosine classification on the corrupted query."""
    # Normalise queries for cosine similarity
    q_norms = np.linalg.norm(queries, axis=1, keepdims=True)
    safe_q = queries / np.where(q_norms > 1e-12, q_norms, 1.0)
    # patterns are already unit‑norm
    cosines = safe_q @ model.X.T                    # shape (n_queries, K)
    preds = np.argmax(cosines, axis=1)
    return float(np.mean(preds == truths))


# --------------------------------------------------------------------------- #
# Dynamics‑based retrieval accuracy
# --------------------------------------------------------------------------- #
def retrieval_accuracy(model: PCAMModel,
                       agent,
                       queries: np.ndarray,
                       truths: np.ndarray) -> float:
    correct = 0
    for q, t in zip(queries, truths):
        pi = agent.predict_precision(q)
        a_star = model.run(q, pi, u_const=q)
        if model.classify(a_star) == int(t):
            correct += 1
    return correct / len(queries)


# --------------------------------------------------------------------------- #
# Anisotropy helpers
# --------------------------------------------------------------------------- #
def per_pattern_spread(model: PCAMModel, pi: np.ndarray, pattern: np.ndarray) -> float | None:
    """μ_max / μ_min of Π^(1/2) H Π^(1/2) at the pattern's true attractor."""
    pi = model.clip_and_normalise(pi)
    H = model.hessian(pattern)
    H = 0.5 * (H + H.T)
    eig_H = np.linalg.eigvalsh(H)
    if eig_H.min() <= 0:
        return None
    pi_sqrt = np.sqrt(pi)
    S = (pi_sqrt[:, None] * H) * pi_sqrt[None, :]
    S = 0.5 * (S + S.T)
    eigs = np.linalg.eigvalsh(S)
    eigs = eigs[eigs > 1e-9]
    if len(eigs) < 2:
        return None
    return float(eigs.max() / eigs.min())


def anisotropy_spread(model: PCAMModel,
                      agent,
                      pattern_indices: list[int],
                      probe_sigma: float = 0.05,
                      seed: int = 0) -> float:
    rng = np.random.default_rng(seed)
    spreads = []
    for idx in pattern_indices:
        pattern = model.X[idx]
        probe = pattern + rng.standard_normal(model.N) * probe_sigma
        n = np.linalg.norm(probe)
        if n > 1e-12:
            probe = probe / n
        pi = agent.predict_precision(probe)
        s = per_pattern_spread(model, pi, pattern)
        if s is not None:
            spreads.append(s)
    return float(np.mean(spreads)) if spreads else float("inf")


def anisotropy_reductions(model: PCAMModel,
                          agent,
                          pattern_indices: list[int],
                          probe_sigma: float = 0.05,
                          seed: int = 0) -> list[dict[str, float]]:
    """Return per‑pattern spread for agent and baseline (Π=I)."""
    rng = np.random.default_rng(seed)
    results = []
    for idx in pattern_indices:
        pattern = model.X[idx]
        probe = pattern + rng.standard_normal(model.N) * probe_sigma
        n = np.linalg.norm(probe)
        if n > 1e-12:
            probe = probe / n

        pi_agent = agent.predict_precision(probe)
        spread_agent = per_pattern_spread(model, pi_agent, pattern)

        # Baseline: identity precision
        pi_base = np.ones(model.N)
        spread_base = per_pattern_spread(model, pi_base, pattern)

        if spread_agent is not None and spread_base is not None and spread_base > 0:
            reduction = spread_base / spread_agent
        else:
            reduction = 1.0   # fallback if not in basin

        results.append({
            "baseline_spread": round(spread_base, 4) if spread_base else None,
            "agent_spread": round(spread_agent, 4) if spread_agent else None,
            "reduction": round(reduction, 4),
        })
    return results


def summarise_anisotropy(pairs: list[dict[str, float]]) -> dict[str, float]:
    """Aggregate list of per‑pattern results into a single dict."""
    base = [p["baseline_spread"] for p in pairs if p["baseline_spread"] is not None]
    agent = [p["agent_spread"] for p in pairs if p["agent_spread"] is not None]
    reductions = [p["reduction"] for p in pairs]
    return {
        "baseline_spread": float(np.mean(base)) if base else float("inf"),
        "agent_spread": float(np.mean(agent)) if agent else float("inf"),
        "reduction": float(np.mean(reductions)) if reductions else 1.0,
    }