# adapters/myteam.py
from __future__ import annotations
from typing import Any
import numpy as np
from concurrent.futures import ThreadPoolExecutor, as_completed
from adapter import Adapter
from pcam_model import PCAMModel

class Engine(Adapter):
    def __init__(self, stored_patterns, model_params):
        self.X = np.asarray(stored_patterns, dtype=np.float64)
        self.K, self.N = self.X.shape

        # If you want to try float32, cast here:
        # self.X = self.X.astype(np.float32)

        # Use a smaller T_max if possible
        t_max = model_params.get("T_max", 500)
        # Pass it to PCAMModel (or override)
        model_params["T_max"] = t_max

        self._fast = PCAMModel(
            self.X, R=model_params["R"], eta=model_params["eta"],
            beta=model_params["beta"], dt=model_params["dt"],
            T_max=t_max, tol=model_params["tol"],
            T_in=model_params.get("T_in", 100),
            pi_min=model_params["pi_min"], pi_max=model_params["pi_max"],
        )

        # Option: use diagonal of Hessian instead of inverse
        use_diag_hessian = model_params.get("use_diag_hessian", False)

        self._attractors = np.empty((self.K, self.N), dtype=self.X.dtype)
        self._pi_best = np.empty((self.K, self.N), dtype=self.X.dtype)

        # Parallel processing of patterns
        def process_one(k):
            attractor = self._fast.find_equilibrium(self.X[k])
            if use_diag_hessian:
                # Approximate inverse diagonal as 1 / diag(H)
                H = self._fast.hessian(self.X[k])
                diag_H = np.diag(H)
                # avoid division by zero
                diag_inv = np.where(np.abs(diag_H) > 1e-12, 1.0 / diag_H, 1e-8)
                diag_inv = np.maximum(diag_inv, 1e-8)
            else:
                H = self._fast.hessian(self.X[k])
                H = 0.5 * (H + H.T)
                try:
                    H_inv = np.linalg.inv(H)
                except np.linalg.LinAlgError:
                    H_inv = np.linalg.pinv(H)
                diag_inv = np.diag(H_inv)
                diag_inv = np.maximum(diag_inv, 1e-8)
            pi = self._fast.clip_and_normalise(diag_inv)
            return k, attractor, pi

        # Use a thread pool (or process pool for CPU‑heavy ops)
        with ThreadPoolExecutor(max_workers=4) as executor:
            futures = [executor.submit(process_one, k) for k in range(self.K)]
            for future in as_completed(futures):
                k, att, pi = future.result()
                self._attractors[k] = att
                self._pi_best[k] = pi

        self._class_temp = 4.0
        self._gate_temp  = 12.0

    def predict_precision(self, corrupted_query):
        q = np.asarray(corrupted_query, dtype=self._attractors.dtype)
        nrm = np.linalg.norm(q)
        if nrm > 1e-12:
            q = q / nrm

        sims = self._attractors @ q
        sims_max = sims.max()
        w = np.exp(self._class_temp * (sims - sims_max))
        w = w / w.sum()

        att_norms = np.linalg.norm(self._attractors, axis=1, keepdims=True)
        att_unit = self._attractors / np.maximum(att_norms, 1e-12)
        diff = q[None, :] - att_unit
        gate = np.exp(-self._gate_temp * (diff ** 2))

        blended = w[:, None] * gate * self._pi_best
        pi = blended.sum(axis=0)
        return np.clip(pi, 1e-3, 1e3)