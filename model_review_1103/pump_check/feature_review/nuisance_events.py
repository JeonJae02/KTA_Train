"""반응하면 안 되는 사건 — 설비는 그대로인데 운전 조건만 바뀔 때 피처 8개가 얼마나 움직이나.

  N1 Auto-Cal (회전수 보정, SV→Hz 대응만 바뀜)     : 같은 날 보정 전 5시간 ↔ 보정 뒤 5시간 (앞뒤 30분 뺌)
  N2 온도 (원료 점도)                               : 같은 펌프·같은 날 안에서 온도 차이 → z 기울기 × 펌프의 전체 온도 범위(p5~p95)
  N3 레시피 Hz (SV 단계) · 직전 대비 Hz 변경         : 같은 펌프·날·묶음 안에서 SV 단계별 중앙값의 차이 / Hz 바뀐 직후 사이클
  N4 재가동 직후                                    : 30분 넘게 쉰 뒤 첫 10사이클 ↔ 재가동 30~90분 뒤
크기는 모두 zn 단위(±1 = 정상 한계)이고, 평소 흔들림(out/noise_p95.csv, 4시간 창 |Δz| p95)으로 나눈 배수도 같이 낸다.
사건(반응 사건 E01~E13 · 학습 평가 이벤트)과 Auto-Cal이 있던 펌프·날은 N2~N4 에서 뺀다.

    venv/bin/python model_review_1103/pump_check/feature_review/nuisance_events.py  → out/nuisance_*.csv
"""
import json, os, numpy as np, pandas as pd
from reaction_events import EVENTS, PARTNER, F, KO, OUT

THR = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/v2_2_1/backend/models/pump_cycle/meta.json"
# (id, 이름, 펌프들, 기준 시작, 기준 끝, 뒤 시작, 뒤 끝) — Hz/SV 가 여러 SV 단계에서 한꺼번에 바뀐 시각으로 찾음
AUTOCAL = [
    ("A1", "HD1-1 Auto-Cal 9/30 15:27 (I1 Hz/SV −4.1%)", ["I1", "P1"], "2026-09-30 10:00", "2026-09-30 15:00", "2026-09-30 16:00", "2026-09-30 21:00"),
    ("A2", "HD1-2 Auto-Cal 10/5 15:00 (I2 +1.0%, P2 +0.5%)", ["P2", "I2"], "2026-10-05 09:00", "2026-10-05 14:30", "2026-10-05 15:30", "2026-10-05 21:00"),
    ("A3", "HD1-1 Auto-Cal 11/9 15:30 (I1 −5.1%)", ["I1", "P1"], "2026-11-09 09:30", "2026-11-09 15:00", "2026-11-09 16:00", "2026-11-09 21:00"),
]
AUTOCAL_DAYS = {("I1", "2026-09-28"), ("P1", "2026-09-28"), ("I1", "2026-09-30"), ("P1", "2026-09-30"),
                ("P2", "2026-10-05"), ("I2", "2026-10-05"), ("I1", "2026-11-09"), ("P1", "2026-11-09")}
Z = [f"zn_{f}" for f in F]


def opday(t):
    return (t - pd.Timedelta(hours=6)).dt.strftime("%Y-%m-%d")


def excluded_pump_days(R):
    bad = set(AUTOCAL_DAYS)
    for _, _, p, rs, _, _, ee, _ in EVENTS:
        for q in (p, PARTNER[p]):
            for d in pd.date_range(pd.Timestamp(rs).normalize() - pd.Timedelta(days=1), pd.Timestamp(ee).normalize()):
                bad.add((q, d.strftime("%Y-%m-%d")))
    ev = R[(R.src == "dataset") & (R.event.fillna("") != "")]
    bad |= set(zip(ev.pump, ev.day))
    return bad


def main():
    nz = pd.read_csv(os.path.join(OUT, "noise_p95.csv"), index_col=0).iloc[:, 0]
    R = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    R = R[R.in_scope].sort_values(["pump", "t_start"]).reset_index(drop=True)
    thr = json.load(open(THR))["thresholds"]
    R["alert_ae"] = R.score > R.group.map({k: v["alert"]["cycle"] for k, v in thr.items()})
    R["alert_z"] = R.zmax > R.group.map({k: v["alert"]["zmax"] for k, v in thr.items()})
    R["is_alert"] = R.alert_ae | R.alert_z
    R["day"] = opday(R.t_start)
    R["SVc"] = (R.Hz / R.Hz_SV).round(-1)
    R["gap_min"] = R.groupby("pump").t_start.diff().dt.total_seconds() / 60
    pd.set_option("display.width", 300)
    summary = {}

    # ---------- N1 Auto-Cal ----------
    rows = []
    for aid, name, pumps, rs, re_, es, ee in AUTOCAL:
        for p in pumps:
            d = R[R.pump == p]
            b, a = d[(d.t_start >= rs) & (d.t_start < re_)], d[(d.t_start >= es) & (d.t_start < ee)]
            r = {"id": aid, "사건": name, "펌프": p, "n전": len(b), "n후": len(a),
                 "Hz/SV%": (a.Hz_SV.median() / b.Hz_SV.median() - 1) * 100 if len(b) and len(a) else np.nan,
                 "FT/SV%": (a.FT_SV.median() / b.FT_SV.median() - 1) * 100 if len(b) and len(a) else np.nan,
                 "K%": (a.K.median() / b.K.median() - 1) * 100 if len(b) and len(a) else np.nan,
                 "알림%전": b.is_alert.mean() * 100, "알림%후": a.is_alert.mean() * 100}
            for f in F:
                r[f] = a[f"zn_{f}"].median() - b[f"zn_{f}"].median()
            rows.append(r)
    A = pd.DataFrame(rows)
    A.to_csv(os.path.join(OUT, "nuisance_autocal.csv"), index=False, encoding="utf-8-sig")
    print("== N1 Auto-Cal: Δz (뒤 − 전)")
    print(A.rename(columns=KO).round(2).to_string(index=False))
    summary["Auto-Cal (최대 |Δz|)"] = A[F].abs().max()

    bad = excluded_pump_days(R)
    N = R[[(p, d) not in bad for p, d in zip(R.pump, R.day)]].copy()
    print(f"\n정상 비교용: {len(N):,} 사이클 (뺀 펌프·날 {len(bad)})")

    # ---------- N2 온도 ----------
    rows = []
    for p, d in N.groupby("pump"):
        g = d.groupby("day")
        x = d.T_C - g.T_C.transform("median")
        rng = d.T_C.quantile(0.95) - d.T_C.quantile(0.05)
        r = {"펌프": p, "T p5": d.T_C.quantile(0.05), "T p95": d.T_C.quantile(0.95), "날 안 T 흔들림(sd)": x.std()}
        for f in F:
            y = d[f"zn_{f}"] - g[f"zn_{f}"].transform("median")
            ok = x.notna() & y.notna()
            slope = np.polyfit(x[ok], y[ok], 1)[0] if ok.sum() > 200 and x[ok].std() > 0.05 else np.nan
            r[f] = slope * rng
        rows.append(r)
    T = pd.DataFrame(rows)
    T.to_csv(os.path.join(OUT, "nuisance_temperature.csv"), index=False, encoding="utf-8-sig")
    print("\n== N2 온도: (날 안 기울기) × (펌프의 온도 범위 p5~p95) = 온도 범위 전체에서 생기는 z 변화")
    print(T.rename(columns=KO).round(2).to_string(index=False))
    summary["온도 (펌프 중 최대 |효과|)"] = T[F].abs().max()

    # ---------- N3 레시피 Hz ----------
    rows = []
    for (p, dday, grp), d in N.groupby(["pump", "day", "group"]):
        if d.SVc.nunique() < 2:
            continue
        base = d[Z].median()
        for s, ds in d.groupby("SVc"):
            if len(ds) >= 30:
                rows.append({"pump": p, "day": dday, "SVc": s, **(ds[Z].median() - base).to_dict()})
    H = pd.DataFrame(rows)
    hz_sv = H[Z].abs().quantile(0.95); hz_sv.index = F
    print(f"\n== N3a SV 단계별 중앙값 − 그 펌프·날·묶음 중앙값, |Δz| (펌프·날·단계 {len(H)}개)")
    print(pd.DataFrame({"중앙": H[Z].abs().median().values, "p95": hz_sv.values}, index=[KO[f] for f in F]).round(2).T.to_string())
    N["hz_jump"] = (N.dHz_prev.abs() / N.Hz) > 0.03
    rows = []
    for (p, dday), d in N.groupby(["pump", "day"]):
        j, k = d[d.hz_jump], d[~d.hz_jump]
        if len(j) >= 10 and len(k) >= 30:
            rows.append({"pump": p, "day": dday, **(j[Z].median() - k[Z].median()).to_dict(),
                         "alert_j": j.is_alert.mean(), "alert_k": k.is_alert.mean()})
    J = pd.DataFrame(rows)
    print(f"\n== N3b 직전 대비 Hz 3% 넘게 바뀐 사이클 − 나머지 (펌프·날 {len(J)}개)")
    print(pd.DataFrame({"중앙(부호)": J[Z].median().values, "|Δz| p95": J[Z].abs().quantile(0.95).values}, index=[KO[f] for f in F]).round(2).T.to_string())
    print(f"   알림 비율: Hz 바뀐 사이클 {J.alert_j.mean()*100:.1f}% vs 나머지 {J.alert_k.mean()*100:.1f}%")
    summary["레시피 SV 단계 (p95)"] = hz_sv
    summary["Hz 변경 직후 (p95)"] = pd.Series(J[Z].abs().quantile(0.95).values, index=F)

    # ---------- N4 재가동 ----------
    N["restart"] = N.gap_min >= 30
    rows = []
    for p, d in N.groupby("pump"):
        d = d.reset_index(drop=True)
        for i in d.index[d.restart]:
            t0 = d.t_start[i]
            seg = d.iloc[i:]
            nxt = seg.index[seg.restart & (seg.index > i)]
            seg = seg.loc[: nxt[0] - 1] if len(nxt) else seg
            first, later = seg.iloc[:10], seg[(seg.t_start >= t0 + pd.Timedelta(minutes=30)) & (seg.t_start < t0 + pd.Timedelta(minutes=90))]
            if len(first) == 10 and len(later) >= 20:
                rows.append({"pump": p, "t0": t0, "gap_min": d.gap_min[i], **(first[Z].median() - later[Z].median()).to_dict(),
                             "alert_first": first.is_alert.mean(), "alert_later": later.is_alert.mean()})
    S = pd.DataFrame(rows)
    S.to_csv(os.path.join(OUT, "nuisance_restart.csv"), index=False, encoding="utf-8-sig")
    print(f"\n== N4 재가동 첫 10사이클 − 재가동 30~90분 뒤 (재가동 {len(S)}번)")
    print(pd.DataFrame({"중앙(부호)": S[Z].median().values, "|Δz| p90": S[Z].abs().quantile(0.9).values}, index=[KO[f] for f in F]).round(2).T.to_string())
    print(f"   알림 비율: 첫 10사이클 {S.alert_first.mean()*100:.1f}% vs 30~90분 뒤 {S.alert_later.mean()*100:.1f}%")
    summary["재가동 첫 10사이클 (p90)"] = pd.Series(S[Z].abs().quantile(0.9).values, index=F)

    # ---------- 요약: 잡음 크기 ÷ 평소 흔들림 ----------
    M = pd.DataFrame(summary).T[F]
    M.loc["평소 흔들림 p95"] = nz[F]
    M.to_csv(os.path.join(OUT, "nuisance_summary.csv"), encoding="utf-8-sig")
    print("\n== 요약: 반응하면 안 되는 사건에서 생긴 |Δz| (zn 단위)")
    print(M.rename(columns=KO).round(2).to_string())

if __name__ == "__main__":
    main()
