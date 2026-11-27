"""H3 열 상태 모델 — POL 저항이 '최근 발열'에 따라 변하는지 1차 열 모델로 맞춘다.

발열  q_i = max(PT − c, 0) × FT × 사이클 시간      (압력차가 노즐에서 열로 바뀌는 양에 비례, 모든 모드 사이클)
열 상태 H(t) = Σ_{t_i < t} q_i · exp(−(t − t_i)/τ) / τ   (= 최근 평균 발열률), 펌프별 생산 중 중앙값으로 나눔
저항  ln K0 = a(펌프 · 날) + β · H/H_med        — 날 고정효과로 노즐 조정 · 탱크 온도 같은 날 단위 변화를 뺀다
τ ∈ {5 … 180분} 중 하루 안 설명력(R²)이 가장 큰 값. ISO 는 대조군(β ≈ 0 이어야).

    venv/bin/python model_review_1103/pump_check/feature_review/thermal.py → out/thermal_fit.csv, out/thermal_k0.pkl
"""
import glob, os, pickle, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
TAUS = [5, 10, 20, 30, 45, 60, 90, 120, 180]
PUMPS = [f"P{i}" for i in range(1, 8)] + [f"I{i}" for i in range(1, 8)]


def heat_events():
    parts = []
    for f in sorted(glob.glob("/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/pump_check/throttle/out/throttle_*.pkl")):
        c = pickle.load(open(f, "rb"))["cycles"]
        if "PT" in c:
            parts.append(c[["pump", "t_start", "PT", "FT", "duration_sec"]])
    return pd.concat(parts).dropna()


def state(ev_t, ev_q, qt, tau_s):
    """사건 (ev_t 초, ev_q) 와 조회 시각 qt(초, 정렬) → 각 조회 시각 직전까지의 지수 감쇠 합 / τ."""
    out = np.zeros(len(qt)); H = 0.0; last = None; j = 0
    for k, t in enumerate(qt):
        while j < len(ev_t) and ev_t[j] < t:
            if last is not None:
                H *= np.exp(-(ev_t[j] - last) / tau_s)
            H += ev_q[j]; last = ev_t[j]; j += 1
        out[k] = H * np.exp(-(t - last) / tau_s) / tau_s if last is not None else 0.0
    return out


def within_r2(y, x, grp):
    y = y - y.groupby(grp).transform("mean"); x = x - x.groupby(grp).transform("mean")
    b = (x * y).sum() / (x * x).sum()
    return b, 1 - ((y - b * x) ** 2).sum() / (y ** 2).sum()


def main():
    A = pd.read_csv(os.path.join(OUT, "a_identify.csv")).set_index("펌프")
    K = pd.read_pickle(os.path.join(OUT, "t3_k0.pkl")).sort_values(["pump", "t"]).reset_index(drop=True)
    E = heat_events()
    t_ref = pd.Timestamp("2026-10-01")
    rows, keep = [], []
    for p in PUMPS:
        e = E[E.pump == p].sort_values("t_start")
        q = (np.clip(e.PT - A.loc[p, "정압 c"], 0, None) * e.FT * e.duration_sec).to_numpy()
        et = (e.t_start - t_ref).dt.total_seconds().to_numpy()
        k = K[K.pump == p].copy()
        qt = (k.t - t_ref).dt.total_seconds().to_numpy()
        k["y"] = np.log(k.K0) * 100
        k["day"] = (k.t - pd.Timedelta(hours=6)).dt.date
        best = None
        for tau in TAUS:
            H = state(et, q, qt, tau * 60.0)
            Hn = pd.Series(H / np.median(H[H > 0]), index=k.index)
            ok = np.isfinite(k.y) & (Hn > 0)
            b, r2 = within_r2(k.y[ok], Hn[ok], k.day[ok])
            rows.append({"pump": p, "tau": tau, "beta": b, "R2_within": r2})
            if best is None or r2 > best[2]:
                best = (tau, b, r2, Hn)
        k["H"] = best[3]; k["tau"] = best[0]; k["beta"] = best[1]
        keep.append(k)
        print(p, "best τ", best[0], "β %.2f" % best[1], "R² %.3f" % best[2], flush=True)
    F = pd.DataFrame(rows); F.to_csv(os.path.join(OUT, "thermal_fit.csv"), index=False, encoding="utf-8-sig")
    KK = pd.concat(keep); KK.to_pickle(os.path.join(OUT, "thermal_k0.pkl"))
    pd.set_option("display.width", 220)
    print("\n== 하루 안 설명력 R² (τ별)"); print(F.pivot(index="pump", columns="tau", values="R2_within").round(3).to_string())
    print("\n== β (ln K0 %, 열 상태가 평소의 1배만큼 늘 때)"); print(F.pivot(index="pump", columns="tau", values="beta").round(2).to_string())

if __name__ == "__main__":
    main()
