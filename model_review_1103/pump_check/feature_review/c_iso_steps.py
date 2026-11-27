"""C (ISO) — 순환 K 계단을 전부 찾고 계단마다 물리로 판정한다.

계단 찾기: 10분 점 기준, 앞 6점(유효) 중앙값 ↔ 뒤 6점 중앙값의 ln 비 |d| 가 max(4%, 6×점 간 흔들림)를 넘고,
          ±12점 안에서 가장 크고, 뒤 18점 중앙값도 같은 방향으로 절반 넘게 유지될 때.
판정 재료 (계단 시각 t 기준 앞뒤 2시간):
  순환 K 변화 · 레시피 K 변화 (같은 비율이면 공통 경로 = 노즐, 레시피만이면 사출 경로)
  짝 POL 순환 · 레시피 지표 변화 (같이 바뀌면 헤드 작업)
  계단이 정지(1시간 넘는 공백)를 사이에 두었나 · 30분 안에 보정이 있었나 · 일지(±1일)
  9월 기준 K(학습 레시피 중앙값) 대비 앞 · 뒤 수준 → 복구인지 새 수준인지

    venv/bin/python model_review_1103/pump_check/feature_review/c_iso_steps.py → out/c_iso_steps.csv
"""
import os, re, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
HEAD = {"I1": ("P1", r"1-1|1번\s*헤드"), "I2": ("P2", r"1-2|1번\s*헤드"), "I3": ("P3", r"2-1|2번\s*헤드"), "I4": ("P4", r"2-2|2번\s*헤드"),
        "I5": ("P5", r"3-1|3번\s*헤드"), "I6": ("P6", r"3-2|3번\s*헤드"), "I7": ("P7", r"4번|4-1|HD4")}


def chg(s, t, h=2):
    b = s[(s.index < t) & (s.index >= t - pd.Timedelta(hours=h * 6))].tail(6)
    a = s[(s.index > t) & (s.index <= t + pd.Timedelta(hours=h * 6))].head(6)
    if len(b) < 3 or len(a) < 3:
        return np.nan
    return (np.log(a.median() / b.median())) * 100


def main():
    S = pd.read_pickle(os.path.join(OUT, "c_series.pkl"))
    A = pd.read_csv(os.path.join(OUT, "a_identify.csv")).set_index("펌프")
    cal = pd.read_csv(os.path.join(OUT, "cal_groups.csv"), parse_dates=["t"])
    cal = cal[cal.n_sv >= 3]
    J = pd.read_csv("/Users/jeonjae/Desktop/KTA/DB_Log/기계실_공무반_정리/02_전체업무.csv").fillna("")
    J["d"] = pd.to_datetime(J.작업일, errors="coerce")
    J = J[J.라인번호.astype(str).isin(["2", "미기재"])]
    R = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    rows = []
    for iso, (pol, pat) in HEAD.items():
        c = A.loc[iso, "정압 c"]
        fit = R[(R.pump == iso) & (R.src == "dataset") & (R.role == "fit") & R.in_scope & (R.FT > 0)]
        k_base = ((fit.PT - c) / fit.FT ** 2 * 1e5).median()
        s = S[(S.pump == iso) & (S["mode"] == "circ")].set_index("t").val.sort_index()
        v = s.to_numpy(); n = len(v)
        d = np.full(n, np.nan)
        for i in range(6, n - 6):
            d[i] = np.log(np.median(v[i:i + 6]) / np.median(v[i - 6:i])) * 100
        noise = np.nanpercentile(np.abs(d), 90)          # 앞뒤 6점 비교값의 평소 크기 (정수 기록이라 MAD 는 0이 됨)
        thr = max(4.0, 3 * noise)
        cand = []
        for i in range(6, n - 6):
            if np.isfinite(d[i]) and abs(d[i]) > thr:
                after18 = np.log(np.median(v[i:i + 18]) / np.median(v[max(0, i - 6):i])) * 100
                if np.sign(after18) == np.sign(d[i]) and abs(after18) > abs(d[i]) / 2:
                    cand.append(i)
        # 3시간 안의 후보는 하나로 (가장 큰 |d|)
        merged = []
        for i in cand:
            if merged and (s.index[i] - s.index[merged[-1]]) < pd.Timedelta(hours=3):
                if abs(d[i]) > abs(d[merged[-1]]):
                    merged[-1] = i
            else:
                merged.append(i)
        cand = merged
        for i in cand:
            t = s.index[i]; tb = s.index[i - 1]
            sr = S[(S.pump == iso) & (S["mode"] == "rec")].set_index("t").val.sort_index()
            pc = S[(S.pump == pol) & (S["mode"] == "circ")].set_index("t").val.sort_index()
            pr = S[(S.pump == pol) & (S["mode"] == "rec")].set_index("t").val.sort_index()
            near = cal[(cal.pump.isin([iso, pol])) & ((cal.t - t).abs() < pd.Timedelta(minutes=60))]
            jj = J[(J.d >= (t - pd.Timedelta(days=1)).normalize()) & (J.d <= t.normalize() + pd.Timedelta(days=1))]
            jj = jj[jj.설비상세.str.contains(pat) | jj.이슈.str.contains(pat)]
            kb, ka = np.median(v[i - 6:i]), np.median(v[i:i + 6])
            rows.append({"pump": iso, "t": t, "공백(분)": (t - tb).total_seconds() / 60,
                         "순환K%": d[i], "레시피K%": chg(sr, t), "짝POL 순환%": chg(pc, t), "짝POL 레시피%": chg(pr, t),
                         "앞/9월": kb / k_base, "뒤/9월": ka / k_base, "보정": ";".join(f"{r.pump} {r.t:%H:%M}" for r in near.itertuples()),
                         "일지": " | ".join(f"{r.작업일[5:10]} {r.설비상세[:30]}→{r.조치[:15]}" for r in jj.itertuples())[:120]})
        print(iso, "흔들림 p90", round(noise, 2), "문턱", round(thr, 1), "계단", len(cand), flush=True)
    T = pd.DataFrame(rows).sort_values("t")
    T.to_csv(os.path.join(OUT, "c_iso_steps.csv"), index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 300); pd.set_option("display.max_colwidth", 120)
    print(T.drop(columns=[]).round(2).to_string(index=False))

if __name__ == "__main__":
    main()
