"""B-3 재가동 — "정지 중 배관 원료가 식어 점도↑" 가설의 판별 시험 (원시 틱).

자동 사이클 사이 30분 넘는 공백마다:
  - 공백 동안 펌프가 순환했나(FT > 0 비율), 멈췄다면 얼마나 멈췄나
  - 마지막 재기동(FT 0 → > 0)부터 첫 자동 사이클까지 미리 순환한 시간
예측: 순환을 계속했으면 상승 ≈ 0, 멈췄을 때만 상승. 미리 순환한 시간이 길수록 상승이 작다(식은 원료를 밀어냄).
  상승 = 첫 10사이클 r_now − 재가동 30 ~ 90분 뒤 r_now  [%]

    venv/bin/python model_review_1103/pump_check/feature_review/b_restart.py → out/b_restart.csv
"""
import os, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
RAW = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/cache/raw/pump"
PUMPS = [f"P{i}" for i in range(1, 8)] + [f"I{i}" for i in range(1, 8)]


def main():
    B = pd.read_pickle(os.path.join(OUT, "b_forms.pkl"))
    B = B[B.src == "replay"].sort_values(["pump", "t_start"])
    days = sorted(f for f in os.listdir(RAW) if f.endswith(".pkl.xz"))
    ft = {}
    for f in days:
        d = pd.read_pickle(f"{RAW}/{f}")
        for p in PUMPS:
            ft.setdefault(p, []).append(d[f"Scale_Out___FT_{p}"].astype(float).clip(upper=10000))
    rows = []
    for p in PUMPS:
        s = pd.concat(ft[p]).sort_index()
        s = s[~s.index.duplicated()]
        on = s > 0
        x = B[B.pump == p].reset_index(drop=True)
        for i in x.index[x.gap_min >= 30]:
            t0, tp = x.t_start[i], x.t_start[i - 1] if i > 0 else None
            if tp is None:
                continue
            g = on[(on.index > tp + pd.Timedelta(minutes=1)) & (on.index < t0)]
            if len(g) < 60:
                continue          # 원시 데이터 없음
            frac = g.mean()
            off_idx = g.index[~g.values]
            # 마지막 재기동 시각: 공백 중 마지막으로 FT 0 이었던 틱
            pre = (t0 - off_idx[-1]).total_seconds() / 60 if len(off_idx) else np.nan
            stop_min = (~g).sum() * 0.5 / 60
            seg = x.iloc[i:i + 300]
            later = seg[(seg.t_start >= t0 + pd.Timedelta(minutes=30)) & (seg.t_start < t0 + pd.Timedelta(minutes=90))]
            if len(later) < 20:
                continue
            rows.append({"pump": p, "t0": t0, "gap_min": x.gap_min[i], "순환비율": frac, "정지분": stop_min, "미리순환분": pre,
                         "상승": seg.r_now.iloc[:10].median() - later.r_now.median(),
                         "상승_11~20": seg.r_now.iloc[10:20].median() - later.r_now.median()})
    S = pd.DataFrame(rows)
    S["원료"] = np.where(S.pump.str.startswith("P"), "POL", "ISO")
    S.to_csv(os.path.join(OUT, "b_restart.csv"), index=False, encoding="utf-8-sig")
    S["공백 동안"] = pd.cut(S.순환비율, [-0.01, 0.02, 0.98, 1.01], labels=["멈춤(순환 2% 미만)", "일부 멈춤", "계속 순환"])
    f = lambda v: f"{v.median():+.2f} ({len(v)})"
    pd.set_option("display.width", 220)
    print("== 첫 10사이클 상승 [%] (재가동 수)"); print(S.pivot_table(index="공백 동안", columns="원료", values="상승", aggfunc=f).to_string())
    P = S[(S.원료 == "POL") & (S.순환비율 < 0.98)].copy()
    P["미리 순환"] = pd.cut(P.미리순환분, [0, 2, 5, 15, 60, 1e4], labels=["2분 미만", "2~5분", "5~15분", "15~60분", "60분+"])
    print("\n== POL, 멈췄던 재가동 — 재기동 뒤 첫 자동 사이클까지 미리 순환한 시간별 상승 [%]")
    print(P.groupby("미리 순환", observed=True).agg(첫10=("상승", f), 다음10=("상승_11~20", f)).to_string())
    P["정지"] = pd.cut(P.정지분, [0, 20, 60, 300, 1e5], labels=["20분 미만", "20~60분", "1~5시간", "5시간+"])
    print("\n== POL, 멈춘 시간별 상승 [%]"); print(P.groupby("정지", observed=True).상승.agg(f).to_string())

if __name__ == "__main__":
    main()
