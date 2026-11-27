"""피처 ① pump_resid (펌프 잔차) — 재료별로 뜯어보기.

pump_resid = (FT/Hz ÷ 기대 FT/Hz − 1) × 100.  재료: FT(안정 구간 중앙값) · Hz(대표 Hz, 0.01 Hz 단위) · PT · μ(탱크 온도 → 점도)
기대 FT/Hz 식을 바꿔 가며 "어느 재료가 어느 잡음을 지우나"를 같은 데이터로 비교한다.

  M0  지금 기준선 JSON 그대로 (POL: Hz 2차 + μ, ISO: 누설 (PT/Hz)/μ)
  Mh  Hz 2차 + (μ−1)                       — POL 지금 식을 다시 맞춤 (ISO에도 적용)
  Ms  누설: a + b·(PT/Hz)/μ                — ISO 지금 식 (POL에도 적용)
  Mhs Hz 2차 + 누설 (PT/Hz)/μ               — 둘 다
  M1  상수 (FT/Hz 평균)                     — 아무 재료도 안 쓴 것 (비교용)
맞춤: 학습 데이터셋 role=fit (09-10~10-03), 2회 반복 3·MAD 잘라냄.  평가: 학습에 안 쓴 정상 날(calib, 재생 10-15~) · 사건.

    venv/bin/python model_review_1103/pump_check/feature_review/f1_pump_resid.py → out/f1_*.csv
"""
import json, os, numpy as np, pandas as pd
from reaction_events import EVENTS, PARTNER, OUT
from nuisance_events import excluded_pump_days, opday

BASE = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/v2_2_1/backend/models/pump_cycle/baseline"
PUMPS = [f"P{i}" for i in range(1, 8)] + [f"I{i}" for i in range(1, 8)]


def design(d, form):
    h = d.Hz.to_numpy(float) / 1000
    s = (d.PT.to_numpy(float) / d.Hz.to_numpy(float) * 1000) / d.mu_rel.to_numpy(float)
    one = np.ones(len(d))
    return {"M1": [one], "Mh": [one, h, h ** 2, d.mu_rel.to_numpy(float) - 1], "Ms": [one, s], "Mhs": [one, h, h ** 2, s]}[form]


def fit(d, form):
    X, y = np.column_stack(design(d, form)), d.FT_Hz.to_numpy(float)
    ok = np.isfinite(X).all(1) & np.isfinite(y)
    for _ in range(3):
        c = np.linalg.lstsq(X[ok], y[ok], rcond=None)[0]
        e = y - X @ c
        mad = np.median(np.abs(e[ok] - np.median(e[ok])))
        ok = ok & (np.abs(e) < 3 * 1.4826 * mad)
    return c


def resid(d, form, c, base=None):
    if form == "M0":
        cc, h, mu = base["pump_coef"], d.Hz / 1000, d.mu_rel
        exp = (cc[0] + cc[1] * h + cc[2] * h ** 2 + cc[3] * (mu - 1)) if base["material"] == "POL" else cc[0] + cc[1] * (d.PT / d.Hz * 1000) / mu
    else:
        exp = np.column_stack(design(d, form)) @ c
    return (d.FT_Hz / exp - 1) * 100


def metrics(N, col):
    """정상 날: 4시간 창 차이 p95 · SV 단계 치우침 p95 · 날 안 온도 효과 · 재생 기간 수준 치우침 (모두 %)"""
    out = {}
    d = N.copy(); d["w"] = d.t_start.dt.floor("4h")
    g = d.groupby(["pump", "w"]); W = g[col].median()[g.size() >= 50]
    out["창 흔들림 p95"] = W.groupby(level=0).diff().abs().quantile(0.95)
    rows = []
    for (p, dd, gr), x in d.groupby(["pump", "day", "group"]):
        if x.SVc.nunique() >= 2:
            m = x[col].median()
            rows += [abs(xs[col].median() - m) for _, xs in x.groupby("SVc") if len(xs) >= 30]
    out["SV 단계 치우침 p95"] = np.quantile(rows, 0.95)
    eff = []
    for p, x in d.groupby("pump"):
        gx = x.groupby("day"); t = x.T_C - gx.T_C.transform("median"); y = x[col] - gx[col].transform("median")
        ok = t.notna() & y.notna()
        if ok.sum() > 200 and t[ok].std() > 0.05:
            eff.append(abs(np.polyfit(t[ok], y[ok], 1)[0] * (x.T_C.quantile(.95) - x.T_C.quantile(.05))))
    out["온도 효과 최대"] = max(eff)
    rep = d[d.src == "replay"].groupby("pump")[col].median().abs()
    out["10~11월 수준 치우침 중앙"] = rep.median()
    return out


def main():
    R = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    R = R[R.in_scope & (R.FT_Hz > 0)].copy()
    R["day"] = opday(R.t_start); R["SVc"] = (R.Hz / R.Hz_SV).round(-1)
    forms = ["M0", "M1", "Mh", "Ms", "Mhs"]
    coefs = {}
    for p in PUMPS:
        base = json.load(open(f"{BASE}/{p}.json"))
        d = R[R.pump == p]
        tr = d[(d.src == "dataset") & (d.role == "fit")]
        for f in forms:
            c = None if f == "M0" else fit(tr, f)
            coefs[(p, f)] = c
            R.loc[d.index, f"res_{f}"] = resid(d, f, c, base)
        # 묶음마다 학습 중앙값을 뺀다 (모델 표준화와 같게 — 안정 출처 치우침 제거)
        for f in forms:
            med = R.loc[tr.index].groupby("group")[f"res_{f}"].median()
            R.loc[d.index, f"res_{f}"] = R.loc[d.index, f"res_{f}"] - R.loc[d.index, "group"].map(med).fillna(0)
    bad = excluded_pump_days(R)
    test = R[(((R.src == "dataset") & (R.role == "calib")) | (R.src == "replay")) & np.array([(p, x) not in bad for p, x in zip(R.pump, R.day)])]
    pd.set_option("display.width", 250)
    for mat, pumps in [("POL", PUMPS[:7]), ("ISO", PUMPS[7:])]:
        T = test[test.pump.isin(pumps)]
        M = pd.DataFrame({f: metrics(T, f"res_{f}") for f in forms}).T
        print(f"\n== {mat} 정상 날 (학습에 안 쓴 날) — 잡음 크기 [%]"); print(M.round(2).to_string())
        M.to_csv(os.path.join(OUT, f"f1_noise_{mat}.csv"), encoding="utf-8-sig")
    rows = []
    for eid, name, p, rs, re_, es, ee, _ in EVENTS:
        for q in (p, PARTNER[p]):
            d = R[R.pump == q]
            b, a = d[(d.t_start >= rs) & (d.t_start < re_)], d[(d.t_start >= es) & (d.t_start < ee)]
            r = {"id": eid, "사건": name, "펌프": q, "PT%": (a.PT.median() / b.PT.median() - 1) * 100}
            for f in forms:
                r[f] = a[f"res_{f}"].median() - b[f"res_{f}"].median()
            rows.append(r)
    E = pd.DataFrame(rows)
    E.to_csv(os.path.join(OUT, "f1_events.csv"), index=False, encoding="utf-8-sig")
    print("\n== 사건 전후 잔차 변화 [%p] (저항 사건은 0이어야, E01·E02·E10은 움직여야)")
    print(E.round(2).to_string(index=False))
    C = pd.DataFrame({f"{p}|{f}": pd.Series(c) for (p, f), c in coefs.items() if c is not None}).T
    C.to_csv(os.path.join(OUT, "f1_coefs.csv"), encoding="utf-8-sig")
    R[["pump", "t_start", "src", "role", "group", "day", "SVc", "Hz", "PT", "FT", "FT_Hz", "mu_rel", "T_C"] + [f"res_{f}" for f in forms]].to_pickle(os.path.join(OUT, "f1_resid.pkl"))

if __name__ == "__main__":
    main()
