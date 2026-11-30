"""P-08 확인 — FT/SV − 1 배합 정확도 규칙을 재생(10-15 ~ 11-22, 자동 운전)에 태워 본다. AE 와 무관한 진단 규칙.

규칙(안):  (펌프, SV) 마다 사이클 순서로 FT/SV − 1 의 10사이클 이동 중앙값 e.
           |e| > 허용치 인 시간이 그 생산일에 15분 넘으면 그 (펌프, SV, 날) 은 '배합 벗어남'.
           3 생산일 연속이면 사람에게 알림 (펌프 경보와 같은 지속 규칙).
10사이클 창 안 IQR 이 2%p 넘으면 측정 불안정으로 보고 세지 않는다.
보정(같은 SV 의 Hz 지령 정수값이 바뀌고 유지) 때는 이동 창을 비운다 — 보정 뒤는 새 구간.

    venv/bin/python model_review_1103/pump_check/stepwise/p08_rule.py → out/p08_*.csv
"""
import glob, os, pickle, sys
import numpy as np, pandas as pd

ROOT = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103"
OUT = os.path.join(ROOT, "pump_check/stepwise/out")
TOLS = [2.0, 3.0, 5.0]
WIN = 10
MIN_PER_DAY = 15.0
IQR_MAX = 2.0       # 10사이클 창 안 흩어짐(IQR, %p)이 이보다 크면 '측정 불안정' — 배합 오차로 세지 않는다 (I7 SV 1030: 짧은 안정 구간에서 +10 ~ 14%)
STREAK = 3


def op_day(t):
    return (t - pd.Timedelta(hours=6)).dt.normalize()


def load():
    parts = []
    for f in sorted(glob.glob(f"{ROOT}/pump_check/throttle/out/throttle_*.pkl")):
        c = pickle.load(open(f, "rb"))["cycles"]
        if "mode" in c:
            parts.append(c[["pump", "t_start", "mode", "FT", "Hz", "FT_SV", "Hz_SV"]])
    r = pd.concat(parts, ignore_index=True)
    r = r[(r["mode"] == "자동 운전") & (r.FT > 0) & r.FT_SV.notna() & (r.Hz_SV > 0)].copy()
    r["t_start"] = pd.to_datetime(r.t_start)
    r["SV"] = (r.Hz / r.Hz_SV).round(-1)
    r["e"] = (r.FT_SV - 1) * 100
    r["day"] = op_day(r.t_start)
    return r.sort_values(["pump", "SV", "t_start"]).reset_index(drop=True)


def main():
    r = load()
    # 보정 구간: 같은 (펌프, SV) 의 Hz 지령(정수)이 바뀌면 새 구간 (Hz_SV 를 0.001 단위로 반올림해 비교)
    r["hzsv"] = r.Hz_SV.round(3)
    r["seg"] = r.groupby(["pump", "SV"]).hzsv.transform(lambda s: (s != s.shift()).cumsum())
    r["e_roll"] = r.groupby(["pump", "SV", "seg"]).e.transform(lambda s: s.rolling(WIN, min_periods=WIN).median())
    r["e_iqr"] = r.groupby(["pump", "SV", "seg"]).e.transform(lambda s: s.rolling(WIN, min_periods=WIN).quantile(.75) - s.rolling(WIN, min_periods=WIN).quantile(.25))
    q = r.groupby(["pump", "SV"]).agg(n=("e", "size"), iqr_med=("e_iqr", "median"), unstable=("e_iqr", lambda v: (v > IQR_MAX).mean()))
    print("측정 불안정 창 비율 > 30% 인 (펌프, SV):", q[(q.n >= 200) & (q.unstable > .3)].round(2).to_dict("index"))
    # 사이클 사이 시간(분) — 같은 펌프 기준, 2분으로 자름
    r = r.sort_values(["pump", "t_start"])
    r["dt_min"] = r.groupby("pump").t_start.diff(-1).abs().dt.total_seconds().clip(upper=120).fillna(0) / 60
    rows, alerts = [], []
    for tol in TOLS:
        r["over"] = (r.e_roll.abs() > tol) & (r.e_iqr <= IQR_MAX)
        m = r[r.over].groupby(["pump", "SV", "day"]).agg(min_over=("dt_min", "sum"), e_med=("e_roll", "median")).reset_index()
        m = m[m.min_over >= MIN_PER_DAY]
        # 3 생산일 연속 (생산일 = 그 펌프가 그 SV 로 돈 날)
        days_run = r.groupby(["pump", "SV"]).day.apply(lambda s: sorted(s.unique())).to_dict()
        for (p, sv), g in m.groupby(["pump", "SV"]):
            run = days_run[(p, sv)]; bad = set(g.day)
            streak, first = 0, None
            for d in run:
                streak = streak + 1 if d in bad else 0
                if streak == STREAK and first is None:
                    first = d
            n_days = len(run)
            rows.append({"허용치%": tol, "pump": p, "SV": sv, "벗어난 날": len(bad), "그 SV 생산일": n_days,
                         "중앙 오차%": round(float(g.e_med.median()), 2), "3일 연속 첫날": None if first is None else first.date()})
    T = pd.DataFrame(rows)
    T.to_csv(f"{OUT}/p08_rule.csv", index=False, encoding="utf-8-sig")
    # 요약
    pd.set_option("display.width", 220); pd.set_option("display.max_rows", 200)
    for tol in TOLS:
        t = T[T["허용치%"] == tol]
        a = t[t["3일 연속 첫날"].notna()]
        print(f"\n== 허용치 ±{tol}%: 벗어난 (펌프, SV, 날) {int(t['벗어난 날'].sum())}개 · (펌프, SV) {len(t)}개 · 3일 연속 알림 {len(a)}개 (펌프 {sorted(a.pump.unique())})")
        print(a.sort_values(["pump", "SV"]).to_string(index=False))
    # 펌프 · SV 별 전체 기간 중앙 오차 분포 (그 SV 사이클 ≥ 200)
    s = r.groupby(["pump", "SV"]).agg(n=("e", "size"), e_med=("e", "median")).reset_index()
    s = s[s.n >= 200]
    print("\n(펌프, SV) 전체 중앙 오차 |e| 분포 (사이클 ≥ 200):", len(s), "개",
          {f">{x}%": int((s.e_med.abs() > x).sum()) for x in (1, 2, 3, 5)})
    s.sort_values("e_med").to_csv(f"{OUT}/p08_sv_bias.csv", index=False, encoding="utf-8-sig")
    print(s.loc[s.e_med.abs() > 2].sort_values("e_med").to_string(index=False))


if __name__ == "__main__":
    main()
