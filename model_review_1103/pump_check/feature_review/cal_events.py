"""보정(Calibration) 감지 — 같은 (펌프, SV)에 쓰인 Hz 정수값이 바뀌고 그 값이 이어지는 순간.

보정은 PLC 의 SV→Hz 표(Cal_Scale_Buff)를 바꾼다. 같은 SV 에 대한 Hz 지령(정수)이 달라지므로 문턱 없이 잡힌다.
보정 순간마다: Hz 지령 변화(%) · FT/SV(목표 대비 실제) 전→후 · FT/Hz(실제 펌프 계수) 전→후 · 피처 zn 전→후.
  전 = 같은 SV 의 직전 20사이클, 후 = 같은 SV 의 직후 20사이클 (새 Hz 값이 5사이클 넘게 이어진 경우만)

    venv/bin/python model_review_1103/pump_check/feature_review/cal_events.py → out/cal_events.csv
"""
import os, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
F = ["pump_resid", "r_phys", "t_self", "decel_half_sec", "release_half_sec", "ft_cv", "pt_std", "P0"]


def main():
    R = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    R = R[R.Hz.notna() & R.Hz_SV.notna() & (R.FT > 0)].sort_values("t_start").copy()
    R["SV"] = (R.Hz / R.Hz_SV).round(1)
    rows = []
    for (p, sv), d in R.groupby(["pump", "SV"]):
        if len(d) < 60:
            continue
        hz = d.Hz.to_numpy(); t = d.t_start.to_numpy()
        i = 1
        while i < len(d) - 5:
            if hz[i] != hz[i - 1] and (hz[i:i + 5] == hz[i]).all() and (hz[max(0, i - 5):i] == hz[i - 1]).all():
                b, a = d.iloc[max(0, i - 20):i], d.iloc[i:i + 20]
                r = {"pump": p, "SV": sv, "t": pd.Timestamp(t[i]), "t_prev": pd.Timestamp(t[i - 1]),
                     "gap_min": (t[i] - t[i - 1]) / np.timedelta64(1, "m"),
                     "Hz%": (hz[i] / hz[i - 1] - 1) * 100,
                     "FT/SV 전": b.FT_SV.median(), "FT/SV 후": a.FT_SV.median(),
                     "FT/Hz%": (a.FT_Hz.median() / b.FT_Hz.median() - 1) * 100}
                for f in F:
                    r[f] = a[f"zn_{f}"].median() - b[f"zn_{f}"].median()
                rows.append(r)
                i += 5
            else:
                i += 1
    E = pd.DataFrame(rows)
    E["hour"] = (E.t - pd.Timedelta(hours=6)).dt.hour + 6
    E["day"] = (E.t - pd.Timedelta(hours=6)).dt.strftime("%m-%d")
    E.to_csv(os.path.join(OUT, "cal_events.csv"), index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 250); pd.set_option("display.max_rows", 200)
    print("보정 순간 수:", len(E))
    print("\n== 펌프별: 순간 수 · Hz 변화 크기 |%| 중앙 · 직전 사이클과 간격(분) 중앙")
    print(E.groupby("pump").agg(n=("t", "size"), dHz_abs_med=("Hz%", lambda s: s.abs().median()),
                                gap_med=("gap_min", "median"), days=("day", "nunique")).round(2).to_string())
    print("\n== 시각 분포 (운영일 기준 시)"); print(E.hour.value_counts().sort_index().to_string())
    # 같은 펌프·같은 시각(10분 안)에 여러 SV가 바뀐 것 = 한 번의 보정
    E = E.sort_values(["pump", "t"])
    E["grp"] = (E.groupby("pump").t.diff() > pd.Timedelta(minutes=30)).cumsum()
    G = E.groupby(["pump", "grp"]).agg(t=("t", "min"), n_sv=("SV", "size"), dHz=("Hz%", "median"),
                                       ftsv_b=("FT/SV 전", "median"), ftsv_a=("FT/SV 후", "median"),
                                       fthz=("FT/Hz%", "median"), resid=("pump_resid", "median"), rphys=("r_phys", "median"),
                                       p0=("P0", "median"), gap=("gap_min", "median")).reset_index()
    G.to_csv(os.path.join(OUT, "cal_groups.csv"), index=False, encoding="utf-8-sig")
    print(f"\n== 보정 묶음 (같은 펌프 30분 안): {len(G)}개")
    print(G.drop(columns="grp").round(3).to_string(index=False))

if __name__ == "__main__":
    main()
