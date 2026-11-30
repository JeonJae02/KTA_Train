"""POL 온도 보정 다시 세우기 — 헤드 쪽 원료 온도 = 탱크 온도 + γ·열 상태.

ln K0 (순환 저항) · ln r (레시피 r_phys, 지금 식) 를 펌프별로:
  (i)  하루 안: a(날) + bT·T_tank            (ii) a(날) + bH·H            (iii) a(날) + bT·T_tank + bH·H
  (iv) 날 사이: 날 평균끼리 ln K = c + bT·T + bH·H  (날 고정효과 없이) → 하루 안 계수와 같아야 물리
물리 비교: 층류면 bT ≈ −B/T² (원료표 B), γ = bH / bT [℃ / 열 상태 1배].
계단 사건이 있던 날 (P2 10-19, P7 10-28 · 11-06, P6 11-10) 은 뺀다.

    venv/bin/python model_review_1103/pump_check/feature_review/thermal_temp.py → out/thermal_temp.csv
"""
import json, os, numpy as np, pandas as pd
from thermal import heat_events, state
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
SET = json.load(open("/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/v2_2_1/backend/models/pump_cycle/pump_settings.json"))
POL = [f"P{i}" for i in range(1, 8)]
BAD = {("P2", "2026-10-19"), ("P7", "2026-10-28"), ("P7", "2026-11-06"), ("P7", "2026-11-07"), ("P6", "2026-11-10")}


def fe_fit(y, X, g):
    """날 고정효과 회귀 → 계수, 하루 안 R²."""
    yd = y - y.groupby(g).transform("mean"); Xd = X - X.groupby(g).transform("mean")
    b = np.linalg.lstsq(Xd.to_numpy(), yd.to_numpy(), rcond=None)[0]
    return b, 1 - ((yd - Xd.to_numpy() @ b) ** 2).sum() / (yd ** 2).sum()


def main():
    A = pd.read_csv(os.path.join(OUT, "a_identify.csv")).set_index("펌프")
    K = pd.read_pickle(os.path.join(OUT, "thermal_k0.pkl"))
    R = pd.read_pickle(os.path.join(OUT, "scored_all.pkl")); R = R[(R.src == "replay") & R.in_scope]
    Bf = pd.read_pickle(os.path.join(OUT, "b_forms.pkl")); Bf = Bf[Bf.src == "replay"]
    E = heat_events(); t_ref = pd.Timestamp("2026-10-01")
    rows = []
    for p in POL:
        B = SET["materials"][SET["pumps"][p]["material"]]["B"]
        # K0 + 탱크 온도 (같은 시각 사이클의 T_C)
        k = K[K.pump == p][["t", "y", "H"]].sort_values("t"); k["t"] = k.t.astype("datetime64[ns]")
        rc = R[R.pump == p][["t_start", "T_C"]].sort_values("t_start"); rc["t_start"] = rc.t_start.astype("datetime64[ns]")
        k = pd.merge_asof(k, rc.rename(columns={"t_start": "t"}), on="t", direction="nearest", tolerance=pd.Timedelta("3s")).dropna()
        # 레시피 r_phys + 같은 τ 열 상태
        e = E[E.pump == p].sort_values("t_start")
        q = (np.clip(e.PT - A.loc[p, "정압 c"], 0, None) * e.FT * e.duration_sec).to_numpy()
        et = (e.t_start - t_ref).dt.total_seconds().to_numpy()
        b = Bf[Bf.pump == p][["t_start", "r_now"]].merge(R[R.pump == p][["t_start", "T_C"]], on="t_start").sort_values("t_start")
        H = state(et, q, (b.t_start - t_ref).dt.total_seconds().to_numpy(), 600.0)
        b["H"] = H / np.median(H[H > 0]); b = b.rename(columns={"t_start": "t", "r_now": "y"}).dropna()
        for name, d in [("순환 K0", k), ("레시피 r_phys", b)]:
            d = d.copy(); d["day"] = (d.t - pd.Timedelta(hours=6)).dt.strftime("%Y-%m-%d")
            d = d[np.array([(p, x) not in BAD for x in d.day]) & (d.H > 0).to_numpy()]
            g = d.day
            bT, r2T = fe_fit(d.y, d[["T_C"]], g)
            bH, r2H = fe_fit(d.y, d[["H"]], g)
            bTH, r2TH = fe_fit(d.y, d[["T_C", "H"]], g)
            dm = d.groupby("day")[["y", "T_C", "H"]].mean()
            dm = dm[d.groupby("day").size() >= 200]
            Xd = np.column_stack([np.ones(len(dm)), dm.T_C, dm.H])
            cd = np.linalg.lstsq(Xd, dm.y.to_numpy(), rcond=None)[0]
            res_sd_before = dm.y.std(); res_sd_after = (dm.y - Xd @ cd).std()
            # 하루 안 계수로 날 평균을 보정했을 때 날 사이 흔들림
            adj = dm.y - bTH[0] * dm.T_C - bTH[1] * dm.H
            rows.append({"pump": p, "대상": name, "원료표 −B/T² %/℃": -B / 295.0 ** 2 * 100,
                         "하루안 bT (T만)": bT[0], "하루안 bT (T+H)": bTH[0], "하루안 bH (T+H)": bTH[1],
                         "R² T만": r2T, "R² H만": r2H, "R² T+H": r2TH,
                         "γ ℃/열상태1": bTH[1] / bTH[0] if abs(bTH[0]) > 0.05 else np.nan,
                         "날사이 bT": cd[1], "날사이 bH": cd[2], "날 수": len(dm),
                         "날평균 sd 전": res_sd_before, "날평균 sd 하루안계수로 보정": adj.std(),
                         "날안 T sd": (d.T_C - d.T_C.groupby(g).transform("mean")).std()})
        print(p, flush=True)
    T = pd.DataFrame(rows); T.to_csv(os.path.join(OUT, "thermal_temp.csv"), index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 320)
    for name in ["순환 K0", "레시피 r_phys"]:
        print(f"\n== {name}  (계수 단위: ln % / ℃, ln % / 열상태 1배)")
        print(T[T.대상 == name].drop(columns="대상").set_index("pump").round(2).to_string())

if __name__ == "__main__":
    main()
