"""펌프 피처 검토용 — 학습 데이터셋(09-10~10-07, DB 입력)과 스로틀 재생(10-15~11-22, 엣지 입력)을
엣지 채점기(CycleScorer)로 다시 채점해 사이클마다 zn_*(부호 있는 편차, ±1=정상 한계)·err_*(AE 피처별 복원 오차²)를 붙인다.

    venv/bin/python model_review_1103/pump_check/feature_review/score_all.py   → out/scored_all.pkl
"""
import glob, os, pickle, sys
from contextlib import redirect_stdout
from io import StringIO
import pandas as pd

ROOT = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103"
OUT = os.path.join(ROOT, "pump_check/feature_review/out")
sys.path.insert(0, ROOT)
from review_lib import backend  # noqa: E402
backend.use("v2.2")
with redirect_stdout(StringIO()):
    from tools_yeji.pump_models.pump_judge import CycleScorer, FEATURES  # noqa: E402

KEEP = ["pump", "t_start", "steady_src", "n_hz_levels", "Hz", "mu_rel", "dHz_prev", "T_C", "FT", "PT", "K", "FT_Hz", "Hz_SV", "FT_SV"] + FEATURES

def main():
    os.makedirs(OUT, exist_ok=True)
    sc = CycleScorer.load()
    mat = {k.split("|")[0]: v["material"] for k, v in sc.stats.items()}
    # 1) 학습 데이터셋 (DB 입력, 알람·정지 사이클 제외)
    ds = pd.read_pickle("/Users/jeonjae/Desktop/KTA/DB_Log/cache/pump_dataset/cycles.pkl.xz")
    ds["FT_Hz"] = ds.FT / ds.Hz
    a = ds[KEEP + ["role", "split", "healthy", "event"]].copy(); a["src"] = "dataset"
    # 2) 스로틀 재생 (엣지 입력, 자동 운전만)
    parts = []
    for f in sorted(glob.glob(os.path.join(ROOT, "pump_check/throttle/out/throttle_*.pkl"))):
        c = pickle.load(open(f, "rb"))["cycles"]
        if "mode" in c:
            parts.append(c[c["mode"] == "자동 운전"][KEEP])
    b = pd.concat(parts, ignore_index=True); b["src"] = "replay"
    C = pd.concat([a, b], ignore_index=True)
    C["material"] = C.pump.map(mat)
    R = sc.score(C)
    R["t_start"] = pd.to_datetime(R.t_start)
    R.to_pickle(os.path.join(OUT, "scored_all.pkl"))
    print(R.groupby("src").size())

if __name__ == "__main__":
    main()
