"""A단계 — 압력 곡선의 물리 계수를 '독립 정보'로 정한다 (맞춤 식을 고르지 않는다).

물리:  PT = c + ΔP(Q)
  c      : 유량 0의 정압 — 펌프가 멈춘 뒤(FT = 0, 10초 넘게) PT 로 직접 잰다
  ΔP(Q)  : 오리피스(노즐, 난류)면 ∝ Q² 이고 점도와 무관. 층류 배관 마찰이면 ∝ μ·Q (전단 묽어짐이면 ∝ Q^n, n<1)
  → 곡선 지수 n = dln(PT−c)/dlnQ 를 두 운전점(순환 · 레시피)에서 잰다. 펌프는 사이클 사이 순환 Hz로 계속 돈다.
  → 온도 민감도 dln(PT−c)/dT 를 순환(고정 Hz, 고정 유량)에서 날 안 변화로 잰다.
     예측: 층류(n≈1)면 ≈ −B/T² (점도 그대로), 오리피스(n≈2)면 ≈ 0.

    venv/bin/python model_review_1103/pump_check/feature_review/a_identify.py → out/a_identify.csv
"""
import json, os, numpy as np, pandas as pd
from a_points import PERIOD, RAW, OUT

SET = json.load(open("/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/v2_2_1/backend/models/pump_cycle/pump_settings.json"))
SHOT_ONLY = {"P3", "I3", "P6", "I6"}   # clean 사이클이 없는 펌프 — 레시피 점은 사출 중(shot) 안정 구간


def load(p, a, b):
    tank = SET["pumps"][p]["tank"]
    out = []
    for day in pd.date_range(a, b):
        f = f"{RAW}/{day:%Y-%m-%d}.pkl.xz"
        if os.path.exists(f):
            d = pd.read_pickle(f)
            out.append(pd.DataFrame({"bu": d[f"Pump_BuildUp_{p}"].astype(float), "hz": d[f"Hz_Out_{p}"].astype(float),
                                     "ft": d[f"Scale_Out___FT_{p}"].astype(float), "pt": d[f"Scale_Out___PT_{p}"].astype(float),
                                     "tc": d[f"Scale_Out___TT_{tank}"].astype(float) / 10.0}, index=d.index))
    t = pd.concat(out)
    return t[(t.pt < 1000) & (t.ft < 60000)]


def main():
    cyc = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    rows = []
    for p, (a, b) in PERIOD.items():
        t = load(p, a, b)
        mat = SET["materials"][SET["pumps"][p]["material"]]
        B = mat["B"]
        # 1) 정압 c
        off = t.ft <= 0
        k = off.groupby(off.ne(off.shift()).cumsum()).cumcount()
        c = t.pt[off & (k >= 20)].median()
        # 2) 순환 운전점 (10분 중앙값)
        circ_hz = t.loc[t.bu == 0, "hz"].mode().iat[0]
        last_bu = t.index.to_series().where(t.bu == 1).ffill()
        since = (t.index.to_series() - last_bu).dt.total_seconds()
        ftd = t.ft.diff().abs().rolling(4).max()
        ci = t[(t.bu == 0) & (t.hz == circ_hz) & (since > 4) & (ftd < 0.03 * t.ft) & (t.ft > 0)]
        cm = ci.resample("10min").median().dropna()
        cm = cm[ci.resample("10min").size().reindex(cm.index) >= 200]
        # 3) 레시피 운전점
        src = "shot" if p in SHOT_ONLY else "clean"
        rc = cyc[(cyc.pump == p) & cyc.in_scope & (cyc.steady_src == src) & (cyc.t_start >= a) & (cyc.t_start < pd.Timestamp(b) + pd.Timedelta(days=1))]
        Qc, Pc = cm.ft.median(), cm.pt.median()
        Qr, Pr = rc.FT.median(), rc.PT.median()
        n_global = np.log((Pr - c) / (Pc - c)) / np.log(Qr / Qc)
        # 레시피 범위 안 지수 (SV 단계별 중앙값으로 회귀)
        g = rc.assign(SVc=(rc.Hz / rc.Hz_SV).round(-1) if "Hz_SV" in rc else rc.Hz).groupby("SVc")[["FT", "PT"]].median()
        g = g[rc.groupby((rc.Hz / rc.Hz_SV).round(-1)).size().reindex(g.index) >= 50] if "Hz_SV" in rc else g
        n_rec = np.polyfit(np.log(g.FT), np.log(g.PT - c), 1)[0] if len(g) >= 3 and g.FT.max() / g.FT.min() > 1.1 else np.nan
        # 4) 온도 민감도 — 순환 10분 점, 날 안에서 (ln(PT−c) − n·lnQ) vs T
        cm = cm.assign(day=(cm.index - pd.Timedelta(hours=6)).date)
        y = np.log(cm.pt - c) - n_global * np.log(cm.ft)
        yy, TT = y - y.groupby(cm.day).transform("median"), cm.tc - cm.tc.groupby(cm.day).transform("median")
        ok = yy.notna() & TT.notna()
        slope = np.polyfit(TT[ok], yy[ok], 1)[0] * 100 if ok.sum() > 30 and TT[ok].std() > 0.1 else np.nan
        # 순환 유량의 날 안 흔들림 (정량 펌프면 고정 Hz에서 일정해야)
        rows.append({"펌프": p, "원료": SET["pumps"][p]["material"], "기간": f"{a}~{b}", "레시피 경로": src,
                     "정압 c": c, "순환 Hz": circ_hz / 100, "Q순환": Qc, "PT순환": Pc, "Q레시피": Qr, "PT레시피": Pr,
                     "n (순환↔레시피)": n_global, "n (레시피 안)": n_rec,
                     "온도 %/℃ 실측": slope, "온도 %/℃ 층류 예측(−B/T²)": -B / (cm.tc.median() + 273.15) ** 2 * 100,
                     "날안 T sd": TT[ok].std(), "순환점 수": int(ok.sum())})
        print(p, "ok", flush=True)
    A = pd.DataFrame(rows)
    A.to_csv(os.path.join(OUT, "a_identify.csv"), index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 260)
    print(A.round(3).to_string(index=False))

if __name__ == "__main__":
    main()
