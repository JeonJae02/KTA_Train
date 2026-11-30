"""P-09 준비 — 학습 기간(9월) 원시 틱에서 사이클마다 순환 유량 FT0 를 뽑는다 (feature_review/t3_k0.py 와 같은 정의).

사이클 시작(BuildUp 0→1) 직전 4틱(2초), 직전 사이클이 끝난 지 6초 넘었을 때만:
  P0 = PT 중앙값, FT0 = FT 중앙값(순환 유량), Hz0 = 순환 Hz
재생 기간(10-15 ~ 11-22)은 feature_review/out/t3_k0.pkl 을 그대로 쓴다.

    venv/bin/python model_review_1103/pump_check/stepwise/ft0_extract.py → out/ft0_sept.pkl
"""
import glob, os, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
RAW = "/Users/jeonjae/Desktop/KTA/DB_Log/cache/pump_raw"
PUMPS = [f"P{i}" for i in range(1, 8)] + [f"I{i}" for i in range(1, 8)]


def main():
    rows = []
    for p in PUMPS:
        for f in sorted(glob.glob(f"{RAW}/{p}/*.pkl.xz")):
            d = pd.read_pickle(f); t = d.index
            need = [f"Pump_BuildUp_{p}", f"Hz_Out_{p}", f"Scale_Out___FT_{p}", f"Scale_Out___PT_{p}", "Auto_Running"]
            if any(c not in d for c in need):
                continue
            bu = d[need[0]].to_numpy(float); hz = d[need[1]].to_numpy(float)
            ft = d[need[2]].to_numpy(float); pt = d[need[3]].to_numpy(float); auto = d["Auto_Running"].to_numpy(float)
            ons = np.where(np.diff(bu) == 1)[0] + 1
            offs = np.where(np.diff(bu) == -1)[0] + 1
            for i in ons:
                k = np.searchsorted(offs, i) - 1
                if k >= 0 and i - offs[k] < 12:
                    continue
                if i < 5:
                    continue
                w = slice(i - 4, i)
                if (bu[w] != 0).any() or (ft[w] <= 0).any() or (pt[w] > 1000).any() or (ft[w] > 10000).any():
                    continue
                rows.append((p, t[i], float(np.median(pt[w])), float(np.median(ft[w])), float(np.median(hz[w])), float(auto[i])))
        print(p, len(rows), flush=True)
    F = pd.DataFrame(rows, columns=["pump", "t", "P0", "FT0", "Hz0", "auto"])
    F.to_pickle(os.path.join(OUT, "ft0_sept.pkl"))
    print(len(F), F.t.min(), F.t.max())


if __name__ == "__main__":
    main()
