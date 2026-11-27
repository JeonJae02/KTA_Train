"""A단계 — 펌프마다 세 운전점을 원시 틱에서 모은다 (저항이 일정했던 기간).

  정지   : Hz 지령 0 · FT 0 이 20틱(10초) 넘게 이어진 뒤의 PT  → 유량 0의 정압 c
  순환   : BuildUp 0 · Hz = 순환 Hz · 직전 BuildUp 끝에서 4초 넘게 지남 · FT 변화 작음 → (Q_c, PT_c)
  레시피 : 사이클 표(자동 운전, clean 묶음)의 안정 구간 중앙값 → (Q, PT)

    venv/bin/python model_review_1103/pump_check/feature_review/a_points.py  → out/a_points.pkl
"""
import os, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
RAW = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/cache/raw/pump"
# 저항이 일정했던 기간 (반응 사건 E10 ~ E13 · 경고 검토에서 본 계단을 피함)
PERIOD = {p: ("2026-10-15", "2026-10-22") for p in ["P1", "I1", "P3", "I3", "P4", "I4", "P5", "I5"]}
PERIOD.update({"P2": ("2026-10-20", "2026-10-27"), "I2": ("2026-10-20", "2026-10-27"),
               "P6": ("2026-11-11", "2026-11-13"), "I6": ("2026-11-11", "2026-11-13"),
               "P7": ("2026-10-29", "2026-11-05"), "I7": ("2026-10-24", "2026-10-31")})


def ticks(p, a, b):
    out = []
    for day in pd.date_range(a, b):
        f = f"{RAW}/{day:%Y-%m-%d}.pkl.xz"
        if not os.path.exists(f):
            continue
        d = pd.read_pickle(f)
        tt = [c for c in d.columns if c.startswith("Scale_Out___TT_")]
        out.append(pd.DataFrame({"bu": d[f"Pump_BuildUp_{p}"].astype(float), "hz": d[f"Hz_Out_{p}"].astype(float),
                                 "ft": d[f"Scale_Out___FT_{p}"].astype(float), "pt": d[f"Scale_Out___PT_{p}"].astype(float),
                                 "auto": d["Auto_Running_PL"].astype(float)}, index=d.index))
    return pd.concat(out)


def main():
    cyc = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    rows = []
    for p, (a, b) in PERIOD.items():
        t = ticks(p, a, b)
        # 정지
        off = (t.hz <= 0) & (t.ft <= 0)
        run = off.ne(off.shift()).cumsum()
        k = off.groupby(run).cumcount()
        st = t[off & (k >= 20)]
        # 순환
        circ_hz = t.loc[t.bu == 0, "hz"].mode().iat[0]
        last_bu = t.index.to_series().where(t.bu == 1).ffill()
        since = (t.index.to_series() - last_bu).dt.total_seconds()
        ftd = t.ft.diff().abs().rolling(4).max()
        ci = t[(t.bu == 0) & (t.hz == circ_hz) & (since > 4) & (ftd < 0.03 * t.ft) & (t.ft > 0)]
        # 레시피 (clean)
        c = cyc[(cyc.pump == p) & cyc.in_scope & (cyc.t_start >= a) & (cyc.t_start < pd.Timestamp(b) + pd.Timedelta(days=1)) & (cyc.steady_src == "clean")]
        rows.append({"pump": p, "period": f"{a}~{b}", "circ_hz": circ_hz,
                     "static_PT_med": st.pt.median(), "static_PT_p10": st.pt.quantile(.1), "static_PT_p90": st.pt.quantile(.9), "n_static": len(st),
                     "Qc": ci.ft.median(), "PTc": ci.pt.median(), "PTc_sd": ci.pt.std(), "n_circ": len(ci),
                     "Q_rec_med": c.FT.median(), "Q_rec_p10": c.FT.quantile(.1), "Q_rec_p90": c.FT.quantile(.9),
                     "PT_rec_med": c.PT.median(), "P0_med": c.P0.median(), "n_rec": len(c),
                     "rec": c[["FT", "PT", "Hz", "T_C", "mu_rel", "P0"]].reset_index(drop=True),
                     "circ": ci[["ft", "pt"]].reset_index(drop=True)})
        print(p, "done", flush=True)
    P = pd.DataFrame(rows)
    P.to_pickle(os.path.join(OUT, "a_points.pkl"))
    pd.set_option("display.width", 250)
    print(P.drop(columns=["rec", "circ"]).round(1).to_string(index=False))

if __name__ == "__main__":
    main()
