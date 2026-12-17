"""B — A단계에서 정한 물리식으로 r_phys 를 다시 계산해 예측을 검증한다 (식을 고르는 게 아니라 A의 물리를 그대로 씀).

  r_now   : 지금 r_phys (기준선 c + R·μ·FT_e + K·FT_e², FT_e = 지령 Hz × r)
  r_nowFT : 지금 식에서 유량만 측정 FT 로 바꿈  → "유량 재료"의 효과만 분리
  r_A_e   : A의 물리식, 유량 = FT_e (지령)
  r_A_ft  : A의 물리식, 유량 = 측정 FT
     ISO : PT = c + K·Q²                          (c = 정지 PT, K = 학습 사이클 중앙값, 점도 없음)
     POL : PT = c + (a + b·Q)·exp(β·(T − T0))     (a·b = A의 순환 · 레시피 두 점 직선, β = A의 실측 온도계수)
  모든 r 은 묶음마다 학습(fit) 중앙값으로 나눠 1로 맞춘 뒤 ln × 100 [%] 로 비교한다.

검증
  ① 토출 결합: 정상 날 4시간 창 Δ(ln r) 를 Δ(pump_resid) 에 회귀 — FT_e 쓰면 기울기 ≈ n, 측정 FT 면 ≈ 0 이어야
  ② 레시피(SV 단계) 치우침 · 창 흔들림 · 온도 효과 · 재가동 첫 10사이클
  ③ 반응 사건 전후 변화 (신호가 살아 있나)

    venv/bin/python model_review_1103/pump_check/feature_review/b_forms.py → out/b_*.csv
"""
import json, os, numpy as np, pandas as pd
from reaction_events import EVENTS, OUT
from nuisance_events import excluded_pump_days, opday

BASE = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/v2_2_1/backend/models/pump_cycle/baseline"
V = ["r_now", "r_nowFT", "r_A_e", "r_A_ft"]


def add_forms(R, A):
    for p, d in R.groupby("pump"):
        b = json.load(open(f"{BASE}/{p}.json")); a = A.loc[p]
        c0, Rv, K0 = b["pt_coef"]
        fte, ft, mu, pt, T = d.Hz * b["r"], d.FT, d.mu_rel, d.PT, d.T_C
        R.loc[d.index, "r_now"] = d.r_phys
        R.loc[d.index, "r_nowFT"] = pt / (c0 + Rv * mu * ft + K0 * ft ** 2)
        c = a["정압 c"]
        if p.startswith("I"):
            tr = d[(d.src == "dataset") & (d.role == "fit")]
            K = ((tr.PT - c) / tr.FT ** 2).median(); Ke = ((tr.PT - c) / (tr.Hz * b["r"]) ** 2).median()
            R.loc[d.index, "r_A_ft"] = (pt - c) / (K * ft ** 2)
            R.loc[d.index, "r_A_e"] = (pt - c) / (Ke * fte ** 2)
        else:
            slope = (a["PT레시피"] - a["PT순환"]) / (a["Q레시피"] - a["Q순환"]); icpt = a["PT순환"] - slope * a["Q순환"] - c
            beta = a["온도 %/℃ 실측"] / 100 if np.isfinite(a["온도 %/℃ 실측"]) else 0.0
            T0 = d[(d.src == "dataset") & (d.role == "fit")].T_C.median()
            g = np.exp(beta * (T - T0))
            fit_r = (d.Hz * b["r"]).median() / d.FT.median()   # FT_e 를 같은 단위로
            R.loc[d.index, "r_A_ft"] = (pt - c) / ((icpt + slope * ft) * g)
            R.loc[d.index, "r_A_e"] = (pt - c) / ((icpt + slope * fte / fit_r) * g)
    for v in V:   # 묶음마다 학습 중앙값으로 정규화 → ln %
        med = R[(R.src == "dataset") & (R.role == "fit")].groupby("group")[v].median()
        R[v] = np.log(R[v] / R.group.map(med)) * 100
    return R


def main():
    A = pd.read_csv(os.path.join(OUT, "a_identify.csv")).set_index("펌프")
    R = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    R = R[R.in_scope & (R.FT > 0) & (R.PT > 0)].sort_values(["pump", "t_start"]).reset_index(drop=True)
    R["day"] = opday(R.t_start); R["SVc"] = (R.Hz / R.Hz_SV).round(-1)
    R["gap_min"] = R.groupby("pump").t_start.diff().dt.total_seconds() / 60
    R = add_forms(R, A)
    bad = excluded_pump_days(R)
    test = R[(((R.src == "dataset") & (R.role == "calib")) | (R.src == "replay")) & np.array([(p, x) not in bad for p, x in zip(R.pump, R.day)])].copy()
    test["mat"] = np.where(test.pump.str.startswith("P"), "POL", "ISO")
    pd.set_option("display.width", 250)

    # ① 토출 결합
    test["w"] = test.t_start.dt.floor("4h")
    W = test.groupby(["pump", "w"])[V + ["pump_resid"]].median()[test.groupby(["pump", "w"]).size() >= 50]
    D = W.groupby(level=0).diff().dropna()
    rows = []
    for p, d in D.groupby(level=0):
        r = {"pump": p, "n_창": len(d), "n (A)": A.loc[p, "n (순환↔레시피)"]}
        for v in V:
            r[v] = np.polyfit(d.pump_resid, d[v], 1)[0] if len(d) > 20 else np.nan
        rows.append(r)
    C = pd.DataFrame(rows).set_index("pump")
    C.to_csv(os.path.join(OUT, "b_coupling.csv"), encoding="utf-8-sig")
    print("== ① 토출 결합: Δln r [%] ÷ Δpump_resid [%] (FT_e 를 쓰면 ≈ −n... 부호: 잔차↑ = 실제 유량↑ → 압력↑ → r↑ 이므로 ≈ +n, 측정 FT 면 ≈ 0)")
    print(C.round(2).to_string())

    # ② 잡음
    out = {}
    for mat in ["POL", "ISO"]:
        T = test[test.mat == mat]
        for v in V:
            m = {}
            g = T.groupby(["pump", "w"]); Wv = g[v].median()[g.size() >= 50]
            m["창 흔들림 p95"] = Wv.groupby(level=0).diff().abs().quantile(0.95)
            offs = []
            for _, x in T.groupby(["pump", "day", "group"]):
                if x.SVc.nunique() >= 2:
                    mm = x[v].median(); offs += [abs(xs[v].median() - mm) for _, xs in x.groupby("SVc") if len(xs) >= 30]
            m["SV 치우침 p95"] = np.quantile(offs, 0.95)
            eff = []
            for _, x in T.groupby("pump"):
                gx = x.groupby("day"); t = x.T_C - gx.T_C.transform("median"); y = x[v] - gx[v].transform("median")
                ok = t.notna() & y.notna()
                if ok.sum() > 200 and t[ok].std() > 0.05:
                    eff.append(abs(np.polyfit(t[ok], y[ok], 1)[0] * (x.T_C.quantile(.95) - x.T_C.quantile(.05))))
            m["온도 효과 최대"] = max(eff)
            rs = []
            for _, x in T.groupby("pump"):
                x = x.reset_index(drop=True)
                for i in x.index[x.gap_min >= 180]:
                    seg = x.iloc[i:i + 200]; t0 = x.t_start[i]
                    later = seg[(seg.t_start >= t0 + pd.Timedelta(minutes=30)) & (seg.t_start < t0 + pd.Timedelta(minutes=90))]
                    if len(later) >= 20:
                        rs.append(seg[v].iloc[:10].median() - later[v].median())
            m["재가동 첫10 중앙"] = np.median(rs)
            out[(mat, v)] = m
    M = pd.DataFrame(out).T
    M.to_csv(os.path.join(OUT, "b_noise.csv"), encoding="utf-8-sig")
    print("\n== ② 정상 날 잡음 [%]"); print(M.round(2).to_string())

    # ③ 사건
    rows = []
    for eid, name, p, rs_, re_, es, ee, _ in EVENTS:
        d = R[R.pump == p]
        b, a = d[(d.t_start >= rs_) & (d.t_start < re_)], d[(d.t_start >= es) & (d.t_start < ee)]
        rows.append({"id": eid, "사건": name, "펌프": p, **{v: a[v].median() - b[v].median() for v in V}})
    E = pd.DataFrame(rows)
    E.to_csv(os.path.join(OUT, "b_events.csv"), index=False, encoding="utf-8-sig")
    print("\n== ③ 반응 사건 전후 [%]"); print(E.round(1).to_string(index=False))
    R[["pump", "t_start", "src", "role", "group", "day", "SVc", "gap_min"] + V].to_pickle(os.path.join(OUT, "b_forms.pkl"))

if __name__ == "__main__":
    main()
