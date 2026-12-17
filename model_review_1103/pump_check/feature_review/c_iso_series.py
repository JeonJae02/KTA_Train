"""C (ISO) — 저항 시계열: 순환 K(원시 틱) · 레시피 K(사이클 표) · 짝 POL 저항 지표, 10분 중앙값.

  ISO 순환 K  = (PT − c) / FT²    (BuildUp 꺼짐 · 순환 Hz · 끝난 지 4초 넘음 · FT 안정)
  ISO 레시피 K = (PT − c) / FT²    (자동 운전 사이클 안정 구간, 주 경로 clean · 없으면 shot)
  POL 지표    = (PT − c) / FT      (층류 근사 — 같은 순간 비교용 상대값)
  c = A단계 정지 PT.  기간: 원시 캐시가 있는 10-15 ~ 11-22.

    venv/bin/python model_review_1103/pump_check/feature_review/c_iso_series.py → out/c_series.pkl
"""
import os, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
RAW = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/cache/raw/pump"
PUMPS = [f"I{i}" for i in range(1, 8)] + [f"P{i}" for i in range(1, 8)]
SHOT_ONLY = {"P3", "I3", "P6", "I6"}


def circ_10min(d, p, c):
    t = pd.DataFrame({"bu": d[f"Pump_BuildUp_{p}"].astype(float), "hz": d[f"Hz_Out_{p}"].astype(float),
                      "ft": d[f"Scale_Out___FT_{p}"].astype(float), "pt": d[f"Scale_Out___PT_{p}"].astype(float)}, index=d.index)
    t = t[(t.pt < 1000) & (t.ft < 10000)]
    if (t.bu == 0).sum() < 100:
        return None
    circ_hz = t.loc[(t.bu == 0) & (t.ft > 0), "hz"].mode()
    if circ_hz.empty:
        return None
    last_bu = t.index.to_series().where(t.bu == 1).ffill()
    since = (t.index.to_series() - last_bu).dt.total_seconds()
    ftd = t.ft.diff().abs().rolling(4).max()
    ci = t[(t.bu == 0) & (t.hz == circ_hz.iat[0]) & (since > 4) & (ftd < 0.03 * t.ft) & (t.ft > 0)]
    m = ci.resample("10min").median(); n = ci.resample("10min").size()
    m = m[n >= 120].dropna()
    k = (m.pt - c) / m.ft ** 2 * 1e5 if p.startswith("I") else (m.pt - c) / m.ft * 100
    return pd.DataFrame({"pump": p, "mode": "circ", "val": k, "ft": m.ft, "pt": m.pt})


def main():
    A = pd.read_csv(os.path.join(OUT, "a_identify.csv")).set_index("펌프")
    parts = []
    for f in sorted(os.listdir(RAW)):
        d = pd.read_pickle(f"{RAW}/{f}")
        for p in PUMPS:
            r = circ_10min(d, p, A.loc[p, "정압 c"])
            if r is not None:
                parts.append(r)
        print(f, flush=True)
    cyc = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    cyc = cyc[(cyc.src == "replay") & cyc.in_scope & (cyc.FT > 0)]
    for p in PUMPS:
        src = "shot" if p in SHOT_ONLY else "clean"
        x = cyc[(cyc.pump == p) & (cyc.steady_src == src)].set_index("t_start").sort_index()
        c = A.loc[p, "정압 c"]
        v = (x.PT - c) / x.FT ** 2 * 1e5 if p.startswith("I") else (x.PT - c) / x.FT * 100
        m = v.resample("10min").median(); n = v.resample("10min").size()
        m = m[n >= 5].dropna()
        parts.append(pd.DataFrame({"pump": p, "mode": "rec", "val": m}))
    S = pd.concat(parts).reset_index().rename(columns={"index": "t", "Time": "t", "t_start": "t"})
    S.to_pickle(os.path.join(OUT, "c_series.pkl"))
    print(S.groupby(["pump", "mode"]).val.describe()[["count", "50%"]].round(3).to_string())

if __name__ == "__main__":
    main()
