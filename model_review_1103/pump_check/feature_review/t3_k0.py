"""T3' — P0 를 순환 유량으로 나눈 K0 를 사이클마다 계산해 보정에 강건한지 시험 (원시 틱).

사이클 시작(BuildUp 0→1) 직전 4틱(2초) — 직전 사이클 끝에서 4초 넘게 지났을 때만(순환이 안정):
  P0  = PT 중앙값,  FT0 = FT 중앙값(순환 유량),  Hz0 = 순환 Hz
  K0  = (P0 − c) / FT0²  (ISO, 오리피스)   |   (P0 − c) / FT0  (POL, 층류 근사)     c = 정지 PT (A단계)
같은 사이클의 Hz/SV(보정 상태) 도 붙인다.

    venv/bin/python model_review_1103/pump_check/feature_review/t3_k0.py → out/t3_k0.pkl
"""
import os, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
RAW = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/cache/raw/pump"
PUMPS = [f"P{i}" for i in range(1, 8)] + [f"I{i}" for i in range(1, 8)]


def main():
    A = pd.read_csv(os.path.join(OUT, "a_identify.csv")).set_index("펌프")
    rows = []
    for f in sorted(os.listdir(RAW)):
        d = pd.read_pickle(f"{RAW}/{f}"); t = d.index
        auto = d["Auto_Running_PL"].to_numpy(float)
        for p in PUMPS:
            bu = d[f"Pump_BuildUp_{p}"].to_numpy(float); hz = d[f"Hz_Out_{p}"].to_numpy(float)
            ft = d[f"Scale_Out___FT_{p}"].to_numpy(float); pt = d[f"Scale_Out___PT_{p}"].to_numpy(float); sv = d[f"g_s_SV_{p}"].to_numpy(float)
            c = A.loc[p, "정압 c"]
            ons = np.where(np.diff(bu) == 1)[0] + 1
            last_off = -10**9
            offs = set(np.where(np.diff(bu) == -1)[0] + 1)
            off_list = np.array(sorted(offs))
            for i in ons:
                prev_off = off_list[off_list < i]
                if len(prev_off) and i - prev_off[-1] < 12:      # 끝난 지 6초 안 → 순환 안정 전
                    continue
                if i < 5 or auto[i] < 1:
                    continue
                w = slice(i - 4, i)
                if (bu[w] != 0).any() or (ft[w] <= 0).any() or (pt[w] > 1000).any() or (ft[w] > 10000).any():
                    continue
                P0, F0 = np.median(pt[w]), np.median(ft[w])
                j = min(i + 8, len(hz) - 1)
                rows.append({"pump": p, "t": t[i], "P0": P0, "FT0": F0, "Hz0": np.median(hz[w]),
                             "K0": (P0 - c) / F0 ** 2 * 1e5 if p[0] == "I" else (P0 - c) / F0 * 100,
                             "SV": sv[j], "Hz": hz[j]})
        print(f, flush=True)
    K = pd.DataFrame(rows); K["HzSV"] = K.Hz / K.SV
    K.to_pickle(os.path.join(OUT, "t3_k0.pkl"))
    print(len(K))

if __name__ == "__main__":
    main()
