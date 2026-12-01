# tools_yeji/pump_models/pump_adjust.py
"""사이클 피처 보정 — 채점 직전에 pump_resid · r_phys · P0 를 고친다 (2026-11-30, 단계별 재생 S1 · S2 · S3).

    adj = FeatureAdjuster.load(ASSET_DIR, state_path=...)    # adjust.json 이 없으면 None — 보정 없이 예전처럼
    cy  = adj.apply(pump, cy, auto)                          # 사이클마다 (모든 모드). auto = 자동 운전 판정 대상인가

계수는 `model_review_1103/pump_check/stepwise/make_adjust.py` 가 정상 날로 맞춰 adjust.json 에 쓴다. 근거: 단계별_성능.md · 모델_수정_예정.md

S1 온도 보정 (P-07 · P-13 · P-14 · P-15)
  - ISO pump_resid = FT/Hz ÷ (a + b·PT/Hz×1000) − 1   (점도 μ 를 쓰지 않는 누설식)
  - ISO r_phys     = PT ÷ (c + K·(Hz·r)²)
  - POL 열 상태 H  = 사이클마다 (PT − c)·FT·길이 를 τ = 10분으로 지수 감쇠 누적한 값 ÷ 기준 중앙값 (이 사이클 직전까지, 모든 모드)
    r_phys ← r_phys_base · exp(−β_r·(H − 1)/100),  P0 ← c + (P0 − c)·exp(−(β_p0·(H − 1) + β_t·(T − T0))/100)
    r_phys_base: 탱크 온도 센서가 자기 경로에 있는 P1 · P5 만 μ 포함 기준선, 나머지는 μ 없는 c0 + R·FT_e + K·FT_e²
S2 계단 뒤 새 정상 (P-05 · P-10) — 자동 운전 사이클만
  - y = 100·ln(P0 − c). 앞 30 · 뒤 30 사이클 중앙값 차이가 문턱(정상 반폭의 절반) 이상이고 표준오차의 5배 이상이면 후보,
    커지는 동안 따라가고 10사이클 뒤에도 새 수준 쪽이면 확정
  - 새 수준이 정상 반폭 안이면 그 수준을 기준으로 다시 잡는다(P0 · r_phys 를 기준 수준으로 되돌림). 밖이면 그대로 — 경보 대상
  - auto_adopt = false 인 펌프(사람이 '진행 중인 이상'으로 둔 펌프)는 계단을 기록만 하고 새 정상으로 받지 않는다
  - 자동 운전이 3일 넘게 끊겼다 다시 시작하면, 처음 30사이클 수준으로 같은 규칙을 한 번 적용한다(그 사이 계단을 못 봤을 수 있다)
S3 레시피 치우침 (P-11)
  - r_phys ← r_phys · exp(−표[(펌프, 묶음, SV)]/100). 표에 없는 SV 는 0

상태(열 상태 누적값, 계단 감지 창, 다시 잡은 기준)는 state_path 에 JSON 으로 저장한다(운영일이 바뀔 때 · save_every_sec 마다).
없으면 처음부터 — 열 상태는 10분이면 차고, 계단 기준은 adjust.json 의 init(기준선을 맞춘 기간 끝의 값)에서 시작한다.
"""
import json
import os
from collections import deque

import numpy as np
import pandas as pd

ADJUST_FILE = "adjust.json"
TAU_SEC = 600.0
STEP_W = 30
Z_STEP = 5.0
CONFIRM_N = 10
GAP_SEC = 3 * 86400
BUF = 2 * STEP_W + CONFIRM_N + 5


def _sv(cy):
    hz, hzsv = cy.get("Hz"), cy.get("Hz_SV")
    if hz is None or hzsv is None or not np.isfinite(hz) or not np.isfinite(hzsv) or hzsv == 0:
        return None
    return float(round(hz / hzsv, -1))


def _group(pump, cy):
    single = "single" if int(cy.get("n_hz_levels", 1) or 1) == 1 else "multi"
    return f"{pump}|{cy.get('steady_src', 'none')}|{single}"


def _f(x):
    try:
        x = float(x)
    except (TypeError, ValueError):
        return np.nan
    return x


class _Steps:
    """한 펌프의 계단 감지 (자동 운전 사이클 순서, 인과적). harness.detect_steps 를 한 사이클씩."""

    def __init__(self, st=None):
        st = st or {}
        self.y = deque(st.get("y", []), maxlen=BUF)          # 100·ln(P0 − c)
        self.e = deque(st.get("e", []), maxlen=BUF)          # 100·ln r_phys − 그 SV 기준
        self.n = int(st.get("n", 0))                          # 지난 계단 확정 · 공백 뒤 센 사이클 수 (절대 위치)
        self.seg = int(st.get("seg", 0))
        self.best = tuple(st["best"]) if st.get("best") else None   # (n, s, d)
        self.gap_n = st.get("gap_n")                          # 공백 뒤 센 사이클 수 (None = 공백 검사 없음)

    def dump(self):
        return {"y": list(self.y), "e": list(self.e), "n": self.n, "seg": self.seg,
                "best": list(self.best) if self.best else None, "gap_n": self.gap_n}

    def _win(self, a, b):
        """절대 위치 [a, b) 의 y (버퍼 안에 있어야 함)."""
        k0 = self.n - len(self.y)
        return np.array(list(self.y)[a - k0:b - k0], float)

    def push(self, y, e, k, off):
        """사이클 하나. 반환: 새 기준 (off_p, off_r) 또는 None, 계단 기록 dict 또는 None."""
        self.y.append(y); self.e.append(e)
        n = self.n; self.n += 1
        W, thr, half = STEP_W, k["thr"], k["p0_half"]
        new, rec = None, None
        # 공백 뒤 첫 W 사이클 수준 검사
        if self.gap_n is not None:
            self.gap_n += 1
            if self.gap_n == W:
                lv0 = float(np.median(list(self.y)[-W:])) - k["ref_p0"]
                if abs(lv0 - off[0]) >= thr:
                    r0 = float(np.median(list(self.e)[-W:]))
                    adopt = abs(lv0) <= half and k.get("auto_adopt", True)
                    rec = {"kind": "gap", "d_pct": lv0 - off[0], "level_p0": lv0, "level_r": r0, "adopt": adopt}
                    if adopt:
                        new = off = (lv0, r0)
                self.gap_n = None
        if n < 2 * W - 1 or len(self.y) < 2 * W:
            return new, rec
        a, b = self._win(n + 1 - 2 * W, n + 1 - W), self._win(n + 1 - W, n + 1)
        d = float(np.median(b) - np.median(a))
        iqr = max(np.subtract(*np.percentile(b, [75, 25])), np.subtract(*np.percentile(a, [75, 25])))
        se = 1.25 * np.sqrt(2.0 / W) * (iqr / 1.349)
        s = n + 1 - W
        ok = s - W >= self.seg and abs(d) >= thr and abs(d) >= Z_STEP * max(se, 1e-6)
        if self.best is not None:
            bn, bs, bd = self.best
            if ok and np.sign(d) == np.sign(bd) and abs(d) > abs(bd):
                self.best = (n, s, d)
            elif n - bn >= CONFIRM_N:
                before = float(np.median(self._win(bs - W, bs)))
                now = float(np.median(self._win(n - CONFIRM_N + 1, n + 1))) - before
                if np.sign(now) == np.sign(bd) and abs(now) >= thr:
                    k0 = self.n - len(self.y)
                    op = float(np.median(list(self.y)[bs - k0:])) - k["ref_p0"]
                    orr = float(np.median(list(self.e)[bs - k0:]))
                    adopt = abs(op) <= half and k.get("auto_adopt", True)
                    rec = {"kind": "step", "d_pct": bd, "level_p0": op, "level_r": orr, "adopt": adopt}
                    if adopt:
                        new = (op, orr)
                    self.seg = bs
                self.best = None
            return new, rec
        if ok:
            self.best = (n, s, d)
        return new, rec


class FeatureAdjuster:
    def __init__(self, coef, state_path=None, save_every_sec=600):
        self.co = coef["pumps"]
        self.tab = {}
        for p, rows in coef.get("s3", {}).items():
            for g, sv, off in rows:
                self.tab[(p, g, float(sv))] = float(off)
        self.state_path, self.save_every = state_path, save_every_sec
        self.st = {}
        self._last_save = None
        self._day = None
        init = coef.get("init", {})
        for p, k in self.co.items():
            i = init.get(p, {})
            self.st[p] = {"acc": i.get("acc", 0.0), "t": i.get("t"), "off": list(i.get("off", (0.0, 0.0))),
                          "t_auto": i.get("t_auto"), "steps": _Steps(i.get("steps"))}
        if state_path and os.path.exists(state_path):
            self._load(state_path)
        self.log = deque(maxlen=200)                         # 최근 계단 기록 (확인용)

    @classmethod
    def load(cls, asset_dir, state_path=None, **kw):
        path = os.path.join(asset_dir, ADJUST_FILE)
        if not os.path.exists(path):
            return None
        with open(path, encoding="utf-8") as f:
            return cls(json.load(f), state_path=state_path, **kw)

    # ------------------------------------------------------------------ #
    def apply(self, pump, cy, auto):
        """cy: PumpProcessor 출력 + add_baseline_features (dict). 고친 사본을 돌려준다. auto: 자동 운전 판정 대상."""
        k = self.co.get(pump)
        if k is None:
            return cy
        cy = dict(cy)
        st = self.st[pump]
        t = pd.Timestamp(cy["t_start"])
        PT, FT, Hz, P0 = (_f(cy.get(x)) for x in ("PT", "FT", "Hz", "P0"))
        # --- S1 열 상태 (이 사이클 직전까지) ---
        if st["t"] is not None:
            st["acc"] *= np.exp(-max((t - pd.Timestamp(st["t"])).total_seconds(), 0.0) / TAU_SEC)
        H = st["acc"] / TAU_SEC / k["H_med"]
        q = max(PT - k["c"], 0.0) * FT * _f(cy.get("duration_sec"))
        st["acc"] += q if np.isfinite(q) else 0.0
        st["t"] = str(t)
        # --- S1 ---
        if k["material"] == "ISO":
            a, b = k["leak"]
            cy["pump_resid"] = (_f(cy.get("FT_Hz")) / (a + b * (PT / Hz * 1000.0)) - 1.0) * 100.0
            cy["r_phys"] = PT / (k["c"] + k["K"] * (Hz * k["r"]) ** 2)
        else:
            c0, R, K0 = k["pt_coef"]
            fte = Hz * k["r"]
            rb = _f(cy.get("r_phys")) if k["keep_mu"] else PT / (c0 + R * fte + K0 * fte ** 2)
            cy["r_phys"] = rb * np.exp(-k["beta_r"] * (H - 1.0) / 100.0)
            adj = k["beta_p0"] * (H - 1.0) + (k["beta_t"] * (_f(cy.get("T_C")) - k["T0"]) if k["beta_t"] else 0.0)
            cy["P0"] = P0 = k["c"] + (P0 - k["c"]) * np.exp(-adj / 100.0)
        # --- S2 (자동 운전만 감지, 기준은 모든 사이클에) ---
        sv = _sv(cy)
        off_p, off_r = st["off"]                             # 이 사이클은 지금까지의 기준 — 확정된 새 기준은 다음 사이클부터
        if auto and np.isfinite(P0) and np.isfinite(_f(cy.get("r_phys"))):
            if st["t_auto"] is not None and (t - pd.Timestamp(st["t_auto"])).total_seconds() > GAP_SEC:
                st["steps"] = _Steps({"gap_n": 0})
            st["t_auto"] = str(t)
            y = 100.0 * np.log(max(P0 - k["c"], 0.5))
            e = 100.0 * np.log(cy["r_phys"]) - k["ref_r"].get(str(sv), k["ref_r_all"])
            new, rec = st["steps"].push(y, e, k, (off_p, off_r))
            if rec:
                self.log.append({"pump": pump, "t": str(t), **rec})
            if new:
                st["off"] = list(new)
            cy["P0"] = k["c"] + max(P0 - k["c"], 0.5) * np.exp(-off_p / 100.0)
            cy["r_phys"] = cy["r_phys"] * np.exp(-off_r / 100.0)
        # --- S3 ---
        off3 = self.tab.get((pump, _group(pump, cy), sv), 0.0) if sv is not None else 0.0
        cy["r_phys"] = cy["r_phys"] * np.exp(-off3 / 100.0)
        self._maybe_save(t)
        return cy

    # ------------------------------------------------------------------ #
    def dump(self):
        return {p: {"acc": s["acc"], "t": s["t"], "off": list(s["off"]), "t_auto": s["t_auto"], "steps": s["steps"].dump()}
                for p, s in self.st.items()}

    def _load(self, path):
        try:
            with open(path, encoding="utf-8") as f:
                d = json.load(f)
        except (OSError, ValueError):
            return
        for p, s in d.items():
            if p in self.st:
                self.st[p] = {"acc": s["acc"], "t": s["t"], "off": list(s["off"]), "t_auto": s["t_auto"],
                              "steps": _Steps(s["steps"])}

    def _maybe_save(self, t):
        if not self.state_path:
            return
        day = (t - pd.Timedelta(hours=6)).date()
        if self._last_save is None or day != self._day or (t - self._last_save).total_seconds() >= self.save_every:
            self.save()
            self._last_save, self._day = t, day

    def save(self):
        if not self.state_path:
            return
        tmp = self.state_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(self.dump(), f, ensure_ascii=False)
        os.replace(tmp, self.state_path)
