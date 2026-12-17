"""T2 · T3 — 펌프 잔차를 FT/SV 로 보면? P0 는 보정 계수(SV/Hz)를 따라가나?

T2  R0  = pump_resid (지금: FT/Hz ÷ 9월 물리 기대 FT/Hz − 1)
    R1  = FT/SV − 1  (사용자 제안: 지금 FT/Hz ÷ 마지막 보정 때 잰 FT/Hz − 1)
    R1s = R1 에서 ISO 누설만 보정 (그 묶음의 평소 PT 와 지금 PT 차이만큼 기대 FT/Hz 를 고침)
    → 정상 날 잡음 · 보정 순간 · 반응 사건 · ISO 노즐 계단(C) 에서 비교
T3  보정 순간(여러 SV 동시) 앞뒤: 순환 Hz · 순환 FT · P0(=순환 PT) · 순환 K 변화

    venv/bin/python model_review_1103/pump_check/feature_review/t2_ftsv.py → out/t2_*.csv
"""
import json, os, numpy as np, pandas as pd
from reaction_events import EVENTS, OUT
from nuisance_events import excluded_pump_days, opday

BASE = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/v2_2_1/backend/models/pump_cycle/baseline"
V = ["R0", "R1", "R1s"]


def main():
    R = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    R = R[R.in_scope & (R.FT > 0) & R.FT_SV.notna()].sort_values(["pump", "t_start"]).reset_index(drop=True)
    R["day"] = opday(R.t_start); R["SVc"] = (R.Hz / R.Hz_SV).round(-1)
    R["R0"] = R.pump_resid
    R["R1"] = (R.FT_SV - 1) * 100
    R["R1s"] = R.R1
    for p in [f"I{i}" for i in range(1, 8)]:
        b = json.load(open(f"{BASE}/{p}.json")); a, bb = b["pump_coef"]
        d = R[R.pump == p]
        ptm = d.groupby(["group", "SVc"]).PT.transform("median")
        e_now = a + bb * (d.PT / d.Hz * 1000) / d.mu_rel
        e_ref = a + bb * (ptm / d.Hz * 1000) / d.mu_rel
        R.loc[d.index, "R1s"] = ((1 + d.R1 / 100) * e_ref / e_now - 1) * 100
    bad = excluded_pump_days(R)
    test = R[(((R.src == "dataset") & (R.role == "calib")) | (R.src == "replay")) & np.array([(p, x) not in bad for p, x in zip(R.pump, R.day)])].copy()
    test["mat"] = np.where(test.pump.str.startswith("P"), "POL", "ISO")
    test["w"] = test.t_start.dt.floor("4h")
    pd.set_option("display.width", 250)
    # 정상 날 잡음
    out = {}
    for mat in ["POL", "ISO"]:
        T = test[test.mat == mat]
        for v in V:
            g = T.groupby(["pump", "w"]); W = g[v].median()[g.size() >= 50]
            offs = []
            for _, x in T.groupby(["pump", "day", "group"]):
                if x.SVc.nunique() >= 2:
                    mm = x[v].median(); offs += [abs(xs[v].median() - mm) for _, xs in x.groupby("SVc") if len(xs) >= 30]
            eff = []
            for _, x in T.groupby("pump"):
                gx = x.groupby("day"); t = x.T_C - gx.T_C.transform("median"); y = x[v] - gx[v].transform("median"); ok = t.notna() & y.notna()
                if ok.sum() > 200 and t[ok].std() > 0.05:
                    eff.append(abs(np.polyfit(t[ok], y[ok], 1)[0] * (x.T_C.quantile(.95) - x.T_C.quantile(.05))))
            lvl = T.groupby("pump")[v].median().abs().median()
            out[(mat, v)] = {"창 흔들림 p95": W.groupby(level=0).diff().abs().quantile(.95), "SV 치우침 p95": np.quantile(offs, .95),
                             "온도 효과 최대": max(eff), "펌프별 수준 |중앙| 중앙": lvl}
    M = pd.DataFrame(out).T; M.to_csv(os.path.join(OUT, "t2_noise.csv"), encoding="utf-8-sig")
    print("== T2 정상 날 잡음 [%]"); print(M.round(2).to_string())
    # 보정 순간
    cal = pd.read_csv(os.path.join(OUT, "cal_groups.csv"), parse_dates=["t"]); cal = cal[cal.n_sv >= 3]
    rows = []
    for c in cal.itertuples():
        d = R[R.pump == c.pump]
        b = d[(d.t_start < c.t - pd.Timedelta(minutes=2)) & (d.t_start >= c.t - pd.Timedelta(hours=3))]
        a = d[(d.t_start > c.t + pd.Timedelta(minutes=10)) & (d.t_start <= c.t + pd.Timedelta(hours=3))]
        if len(b) > 20 and len(a) > 20:
            rows.append({"pump": c.pump, "t": c.t, "Hz/SV%": c.dHz, **{v: a[v].median() - b[v].median() for v in V},
                         "R1 전": b.R1.median(), "R1 후": a.R1.median()})
    print("\n== T2 보정 순간 전후 [%p]"); print(pd.DataFrame(rows).round(2).to_string(index=False))
    # 반응 사건
    rows = []
    for eid, name, p, rs, re_, es, ee, _ in EVENTS:
        d = R[R.pump == p]
        b, a = d[(d.t_start >= rs) & (d.t_start < re_)], d[(d.t_start >= es) & (d.t_start < ee)]
        rows.append({"id": eid, "사건": name, "펌프": p, **{v: a[v].median() - b[v].median() for v in V}})
    E = pd.DataFrame(rows); E.to_csv(os.path.join(OUT, "t2_events.csv"), index=False, encoding="utf-8-sig")
    print("\n== T2 반응 사건 [%p] (E01·E02·E10 은 움직여야, 저항 사건은 0 이어야)"); print(E.round(2).to_string(index=False))
    # ISO 노즐 계단 (C)
    S = pd.read_csv(os.path.join(OUT, "c_iso_steps_clean.csv"), parse_dates=["t"])
    rows = []
    for s in S.itertuples():
        d = R[R.pump == s.pump]
        b = d[(d.t_start < s.t) & (d.t_start >= s.t - pd.Timedelta(hours=2))]; a = d[(d.t_start > s.t + pd.Timedelta(minutes=10)) & (d.t_start <= s.t + pd.Timedelta(hours=2))]
        if len(b) > 20 and len(a) > 20:
            rows.append({"pump": s.pump, **{v: a[v].median() - b[v].median() for v in V}})
    N = pd.DataFrame(rows)
    print(f"\n== T2 ISO 노즐 계단 {len(N)}개: 잔차가 따라 움직인 크기 |Δ| [%p] 중앙 · p90")
    print(N[V].abs().describe(percentiles=[.5, .9]).loc[["50%", "90%"]].round(2).to_string())
    # T3 — 보정 순간 순환 쪽
    C = pd.read_pickle(os.path.join(OUT, "c_series.pkl")); C = C[C["mode"] == "circ"]
    rows = []
    for c in cal.itertuples():
        x = C[C.pump == c.pump].set_index("t").sort_index()
        b = x[(x.index < c.t - pd.Timedelta(minutes=10)) & (x.index >= c.t - pd.Timedelta(hours=3))]
        a = x[(x.index > c.t + pd.Timedelta(minutes=20)) & (x.index <= c.t + pd.Timedelta(hours=3))]
        if len(b) >= 3 and len(a) >= 3:
            rows.append({"pump": c.pump, "t": c.t, "보정 Hz/SV%": c.dHz, "순환 FT%": (a.ft.median() / b.ft.median() - 1) * 100,
                         "P0(순환 PT)%": (a.pt.median() / b.pt.median() - 1) * 100, "순환 K%": (a.val.median() / b.val.median() - 1) * 100})
    print("\n== T3 보정 순간 전후 순환 쪽 (원시 틱 10분 점, 10-15 이후만)"); print(pd.DataFrame(rows).round(2).to_string(index=False))
    R[["pump", "t_start", "src", "role", "group", "day", "SVc", "PT", "Hz_SV"] + V].to_pickle(os.path.join(OUT, "t2_resid.pkl"))

if __name__ == "__main__":
    main()
