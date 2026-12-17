"""S2 계단 단서 검증 — 재생 기간 계단 95개마다 '조정이냐 고장이냐'를 가를 물리 단서를 잰다.

계단 (pump, t_step) 은 out/S2_steps.csv (src = replay). 피처는 S1(온도 보정) 적용 뒤 값.
창: 계단 앞 30 · 뒤 30 자동 운전 사이클 (감지와 같은 창). 차이는 모두 '뒤 − 앞'.

단서
  수준        계단 뒤 순환 P0 수준 − 9월 기준 (%) · 새 정상으로 받았나
  뒤 모양     뒤 창(0 ~ 30) → 그다음 60 ~ 120사이클 중앙값 변화 (%), 계단 방향 기준 부호(+ = 같은 방향으로 더 감)
  토출        펌프 잔차 변화 (%p) 와 그 z (= 차이 ÷ 중앙값 차이 표준오차)
  경로        레시피 r_phys 변화 (같은 SV끼리, 앞뒤 60사이클) ÷ 순환 P0 변화 → 1 근처 = 공통 경로(노즐)
  짝 펌프     같은 헤드 반대 원료 펌프의 순환 P0 변화 (%) 와 z
  시각        교대 창(15:00 ~ 15:45, 23:15 ~ 24:00) · 정지 사이(앞뒤 사이클 간격 > 60분)
  보정        ±60분 안에 같은 헤드 보정(Hz 지령 정수값 변경, cal_events.csv)
  왕복        24시간 안에 반대 계단으로 앞 수준 ± 문턱 안에 돌아왔나 (사후 정보, 설명용)
  일지        같은 헤드 원료 경로 작업이 계단 날 ~ +3일에 있나 (일지 시각 = 발견 시각)

    venv/bin/python model_review_1103/pump_check/stepwise/step_clues.py → out/step_clues.csv
"""
import json, os, sys
import numpy as np, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__))); sys.argv = sys.argv[:1]
import harness as h  # noqa: E402

FR = h.FR
W = h.STEP_W
PARTNER = {f"P{i}": f"I{i}" for i in range(1, 8)} | {f"I{i}": f"P{i}" for i in range(1, 8)}
HEADPAT = {1: r"1-1", 2: r"1-2", 3: r"2-1", 4: r"2-2", 5: r"3-1|3번\s*헤드", 6: r"3-2|3번\s*헤드", 7: r"4번\s*헤드|4-1|HD4"}
MATERIAL = r"POL|ISO|폴리|이소|펌프|노즐|니들|호스|니플|매터링|미터링|필터"
NOT_MATERIAL = r"유압"


def se_med(a, b):
    iqr = max(np.subtract(*np.percentile(a, [75, 25])), np.subtract(*np.percentile(b, [75, 25])))
    return 1.25 * np.sqrt(2.0 / W) * max(iqr, 1e-6) / 1.349


def main():
    ds, rp = h.load_data()
    rp["H"] = h.heat_state(rp)
    co = json.load(open(f"{h.OUT}/S1_coefs.json"))
    rp = h.apply_s1(rp, co)
    rp = rp[(rp["mode"] == "자동 운전") & rp.P0.notna()].sort_values("t_start")
    rp["SV"] = h._sv(rp)
    st = pd.read_csv(f"{h.OUT}/S2_steps.csv", parse_dates=["t_step", "t_confirm"])
    c2 = json.load(open(f"{h.OUT}/S2_coefs.json"))
    st = st[st.src == "replay"].reset_index(drop=True)
    cal = pd.read_csv(f"{FR}/cal_events.csv", parse_dates=["t"])
    J = pd.read_csv("/Users/jeonjae/Desktop/KTA/DB_Log/기계실_공무반_정리/02_전체업무.csv").fillna("")
    J["d"] = pd.to_datetime(J.작업일, errors="coerce")
    J = J[J.라인번호.astype(str).isin(["2", "미기재"])]
    txt = J.설비상세 + " " + J.이슈 + " " + J.조치
    J = J[txt.str.contains(MATERIAL) & ~txt.str.contains(NOT_MATERIAL)]

    by = {p: d.reset_index(drop=True) for p, d in rp.groupby("pump")}
    rows = []
    for r in st.itertuples():
        p = r.pump; d = by[p]; c = h.A.loc[p, "정압 c"]; k = c2[p]
        y = 100 * np.log((d.P0 - c).clip(lower=0.5)).to_numpy()
        i = int(np.searchsorted(d.t_start.values, np.datetime64(r.t_step)))
        b, a = slice(max(0, i - W), i), slice(i, i + W)
        row = {"pump": p, "t_step": r.t_step, "d_P0%": r.d_pct, "수준%": r.level_p0_vs_ref, "새정상": r.adopt,
               "정상반폭%": k["p0_half"], "빈기간": bool(getattr(r, "gap", False) is True)}
        # 뒤 모양: 뒤 창 → 60 ~ 120 사이클
        if i + 120 <= len(y):
            row["뒤모양%"] = (np.median(y[i + 60:i + 120]) - np.median(y[a])) * np.sign(r.d_pct)
        # 토출
        pr = d.pump_resid.to_numpy()
        pb, pa = pr[b][np.isfinite(pr[b])], pr[a][np.isfinite(pr[a])]
        if len(pb) >= 10 and len(pa) >= 10:
            row["d_잔차%p"] = np.median(pa) - np.median(pb); row["z_잔차"] = row["d_잔차%p"] / se_med(pa, pb)
        # 경로: 같은 SV 레시피 r_phys 변화 ÷ 순환 P0 변화
        bb, aa = d.iloc[max(0, i - 2 * W):i], d.iloc[i:i + 2 * W]
        diffs, ws = [], []
        for sv, g1 in bb.groupby("SV"):
            g2 = aa[aa.SV == sv]
            if len(g1) >= 5 and len(g2) >= 5:
                diffs.append(100 * (np.log(g2.r_phys).median() - np.log(g1.r_phys).median())); ws.append(min(len(g1), len(g2)))
        if diffs:
            row["d_레시피r%"] = float(np.average(diffs, weights=ws)); row["경로비"] = row["d_레시피r%"] / r.d_pct
        # 짝 펌프
        q = PARTNER[p]; dq = by[q]; cq = h.A.loc[q, "정압 c"]
        yq = 100 * np.log((dq.P0 - cq).clip(lower=0.5)).to_numpy()
        j = int(np.searchsorted(dq.t_start.values, np.datetime64(r.t_step)))
        if j >= W and j + W <= len(yq):
            gb, ga = yq[j - W:j], yq[j:j + W]
            if abs((dq.t_start.iloc[j] - r.t_step).total_seconds()) < 3600:
                row["d_짝P0%"] = np.median(ga) - np.median(gb); row["z_짝"] = row["d_짝P0%"] / se_med(ga, gb)
        # 시각 · 정지 사이
        t = r.t_step; hm = t.hour + t.minute / 60
        row["교대창"] = (15.0 <= hm < 15.75) or (hm >= 23.25)
        row["정지사이"] = bool(i > 0 and (d.t_start.iloc[i] - d.t_start.iloc[i - 1]).total_seconds() > 3600)
        row["시각"] = t.strftime("%H:%M")
        # 보정
        hd = int(p[1]); near = cal[(cal.pump.isin([f"P{hd}", f"I{hd}"])) & ((cal.t - t).abs() < pd.Timedelta(minutes=60))]
        row["보정"] = len(near) > 0
        # 왕복 (사후)
        lv_before = np.median(y[b])
        fut = d.t_start.values[i:]; m24 = fut < np.datetime64(t + pd.Timedelta(hours=24))
        yy = y[i:][m24]
        if len(yy) >= 2 * W:
            roll = pd.Series(yy).rolling(W).median().to_numpy()
            row["24h왕복"] = bool(np.nanmin(np.abs(roll[W:] - lv_before)) < k["thr"])
        # 일지
        jj = J[(J.d >= t.normalize()) & (J.d <= t.normalize() + pd.Timedelta(days=3))]
        jj = jj[(jj.설비상세 + " " + jj.이슈).str.contains(HEADPAT[hd])]
        row["일지"] = " | ".join(f"{x.작업일[5:10]} {x.설비상세[:28]}→{x.조치[:10]}" for x in jj.itertuples())
        rows.append(row)
    T = pd.DataFrame(rows)
    T.to_csv(f"{h.OUT}/step_clues.csv", index=False, encoding="utf-8-sig")
    pd.set_option("display.width", 320); pd.set_option("display.max_colwidth", 70); pd.set_option("display.max_rows", 200)
    show = T.copy(); show["t_step"] = show.t_step.dt.strftime("%m-%d %H:%M")
    print(show.drop(columns=["정상반폭%", "시각"]).round(1).to_string(index=False))


if __name__ == "__main__":
    main()
