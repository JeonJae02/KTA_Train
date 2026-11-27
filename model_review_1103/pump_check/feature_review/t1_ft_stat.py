"""T1 — 사이클 FT를 어떤 통계로 잡아야 하나 (원시 틱).

PLC FT(Scale_Out___FT = FT_R_Avg)는 유량계 펄스를 0.5초 세어 ×2, 1초마다 갱신 → 두 틱씩 같은 값, 펄스 1개 단위.
보정은 정속 4초 뒤 이 값을 한 번 읽어 계수(= SV/Hz)를 만든다 → 정상이면 정속(평탄부) FT ≈ SV.
사이클마다 (BuildUp 켜짐 구간) 후보 통계를 SV와 비교한다:
  med   : 안정 구간(대표 Hz 틱에서 앞 5틱, P6·I6 4틱 뺌) 중앙값  — 지금 모델
  mean  : 같은 구간 평균
  max   : 같은 구간 최대
  last4 : 안정 구간 마지막 4틱 중앙값
  trend : 안정 구간 뒤 절반 중앙값 ÷ 앞 절반 − 1 (평탄하면 0)
  + 켜진 뒤 틱 순번별 FT/SV 평균 (언제 평탄해지나)

    venv/bin/python model_review_1103/pump_check/feature_review/t1_ft_stat.py → out/t1_*.csv
"""
import os, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
RAW = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/cache/raw/pump"
DAYS = ["2026-10-21", "2026-10-22", "2026-10-29", "2026-11-04", "2026-11-12", "2026-11-18"]
PUMPS = [f"P{i}" for i in range(1, 8)] + [f"I{i}" for i in range(1, 8)]


def main():
    rows, prof = [], []
    for day in DAYS:
        d = pd.read_pickle(f"{RAW}/{day}.pkl.xz")
        for p in PUMPS:
            bu = d[f"Pump_BuildUp_{p}"].to_numpy(float); hz = d[f"Hz_Out_{p}"].to_numpy(float)
            ft = d[f"Scale_Out___FT_{p}"].to_numpy(float); sv = d[f"g_s_SV_{p}"].to_numpy(float)
            auto = d["Auto_Running_PL"].to_numpy(float)
            st = np.where(np.diff(bu) == 1)[0] + 1; en = np.where(np.diff(bu) == -1)[0] + 1
            k0 = 4 if p in ("P6", "I6") else 5
            for s in st:
                e = en[en > s]
                if not len(e):
                    continue
                e = e[0]
                if e - s < 8 or auto[s:e].min() < 1 or (ft[s:e] > 10000).any():
                    continue
                h = pd.Series(hz[s:e]).mode().iat[0]; svv = pd.Series(sv[s:e]).mode().iat[0]
                idx = np.where(hz[s:e] == h)[0]
                if len(idx) <= k0 + 2 or svv <= 0:
                    continue
                stab = ft[s:e][idx[k0:]]
                half = len(stab) // 2
                rows.append({"pump": p, "day": day, "SV": svv, "n_stab": len(stab), "n_multi": len(np.unique(hz[s:e])),
                             "med": np.median(stab), "mean": stab.mean(), "max": stab.max(), "last4": np.median(stab[-4:]),
                             "trend": np.median(stab[half:]) / np.median(stab[:half]) - 1 if half >= 2 else np.nan})
                if len(np.unique(hz[s:e])) == 1:
                    for j in range(min(e - s, 30)):
                        prof.append((p, j, ft[s + j] / svv))
        print(day, flush=True)
    C = pd.DataFrame(rows); C.to_csv(os.path.join(OUT, "t1_cycles.csv"), index=False, encoding="utf-8-sig")
    P = pd.DataFrame(prof, columns=["pump", "tick", "ft_sv"]).groupby(["pump", "tick"]).ft_sv.median().unstack("pump")
    P.to_csv(os.path.join(OUT, "t1_profile.csv"), encoding="utf-8-sig")
    out = {}
    for p, g in C.groupby("pump"):
        r = {"사이클": len(g), "안정틱 중앙": g.n_stab.median(), "trend 중앙 %": g.trend.median() * 100}
        for s in ["med", "mean", "max", "last4"]:
            ratio = g[s] / g.SV
            r[f"{s}/SV"] = ratio.median()
            # 같은 날 · 같은 SV 안 사이클 간 흔들림 (CV %)
            cv = g.groupby(["day", "SV"])[s].agg(lambda v: v.std() / v.mean() * 100 if len(v) >= 10 else np.nan)
            r[f"{s} CV%"] = cv.median()
        out[p] = r
    pd.set_option("display.width", 260)
    print(pd.DataFrame(out).T.round(3).to_string())
    print("\n== 켜진 뒤 틱 순번별 FT/SV 중앙값 (단일 Hz 사이클)")
    print(P.loc[:16].round(3).T.to_string())

if __name__ == "__main__":
    main()
