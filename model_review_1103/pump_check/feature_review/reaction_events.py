"""반응해야 하는 사건 — 실제 설비 변화 전후에 피처 8개가 어떻게 움직였나.

사건마다 (기준 구간 → 사건 구간) 자동 운전 사이클의 중앙값을 비교한다. 대상 펌프와 짝 펌프(같은 헤드 슬롯)를 같이 본다.
  dz   = 사건 구간 zn 중앙값 − 기준 구간 zn 중앙값   (zn: ±1 = 그 피처의 정상 한계, 학습 99.5%)
  snr  = |dz| ÷ 평소 흔들림 (학습 calib 날, 펌프별 연속 4시간 창 중앙값 차이의 95% 분위, 피처별)
  loss = AE 피처별 복원 오차² 중앙값 (전 → 후),  alert% = 사이클 등급 '알림' 비율 (AE로 / 수준으로)

    venv/bin/python model_review_1103/pump_check/feature_review/reaction_events.py  → out/reaction_*.csv
"""
import json, os, numpy as np, pandas as pd

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
F = ["pump_resid", "r_phys", "t_self", "decel_half_sec", "release_half_sec", "ft_cv", "pt_std", "P0"]
KO = {"pump_resid": "잔차", "r_phys": "r_phys", "t_self": "응답", "decel_half_sec": "감속", "release_half_sec": "해제",
      "ft_cv": "FT흔들", "pt_std": "PT흔들", "P0": "P0"}
PARTNER = {f"P{i}": f"I{i}" for i in range(1, 8)} | {f"I{i}": f"P{i}" for i in range(1, 8)}

# (id, 이름, 대상 펌프, 기준 시작, 기준 끝, 사건 시작, 사건 끝, 물리로 기대하는 반응)
EVENTS = [
    ("E01", "P7 유량계 전조", "P7", "2026-09-16 17:00", "2026-09-16 21:30", "2026-09-16 21:30", "2026-09-17 00:00", "FT 흔들림↑"),
    ("E02", "P7 유량계 고장", "P7", "2026-09-16 14:00", "2026-09-16 21:30", "2026-09-17 06:45", "2026-09-17 11:30", "잔차↓↓ · r_phys 그대로"),
    ("E03", "I1 노즐 저항 증가", "I1", "2026-09-28 06:50", "2026-09-28 12:00", "2026-09-28 12:00", "2026-09-28 18:00", "r_phys↑ P0↑"),
    ("E04", "I1 노즐 저항 감소", "I1", "2026-09-28 18:00", "2026-09-29 00:00", "2026-09-29 06:13", "2026-09-29 11:23", "r_phys↓ P0↓"),
    ("E05", "I3 9/18 계단 (−11%)", "I3", "2026-09-17 06:00", "2026-09-18 11:00", "2026-09-18 13:00", "2026-09-19 00:00", "r_phys↓ P0↓"),
    ("E06", "I7 톱니 하강 (9/21→22)", "I7", "2026-09-21 06:00", "2026-09-21 12:00", "2026-09-22 18:00", "2026-09-23 00:00", "r_phys↓ P0↓"),
    ("E07", "I7 톱니 복귀 (9/23)", "I7", "2026-09-22 12:00", "2026-09-23 00:00", "2026-09-23 06:00", "2026-09-23 18:00", "r_phys↑ P0↑"),
    ("E08", "I7 톱니 재발 (10/5→6)", "I7", "2026-10-05 06:00", "2026-10-05 20:00", "2026-10-06 15:00", "2026-10-07 00:00", "r_phys↓ P0↓"),
    ("E09", "P2 배관 저항 (10/6)", "P2", "2026-10-05 15:30", "2026-10-06 00:00", "2026-10-06 12:00", "2026-10-07 00:00", "r_phys↑ P0↑"),
    ("E10", "P2 펌프 교체 (10/19)", "P2", "2026-10-17 18:00", "2026-10-18 00:00", "2026-10-19 06:50", "2026-10-19 12:00", "잔차 이동"),
    ("E11", "I7 계단 +20% (10/23)", "I7", "2026-10-22 18:00", "2026-10-23 00:00", "2026-10-23 06:30", "2026-10-23 12:00", "r_phys↑ P0↑"),
    ("E12", "P7 계단 −8% (10/28)", "P7", "2026-10-28 06:50", "2026-10-28 09:20", "2026-10-28 09:40", "2026-10-28 14:00", "r_phys↓ P0↓"),
    ("E13", "P6 계단 +7% (11/10)", "P6", "2026-11-10 07:00", "2026-11-10 14:00", "2026-11-10 16:00", "2026-11-10 23:00", "r_phys↑ P0↑"),
]


def noise(R):
    """평소 흔들림: 학습 calib 날(학습에 안 쓴 정상 날), 펌프별 연속 4시간 창 중앙값의 차이 |Δz| 95% 분위."""
    d = R[(R.src == "dataset") & (R.role == "calib") & R.in_scope].copy()
    d["w"] = d.t_start.dt.floor("4h")
    g = d.groupby(["pump", "w"])
    W = g[[f"zn_{f}" for f in F]].median()[g.size() >= 50]
    return pd.Series({f: W[f"zn_{f}"].groupby(level=0).diff().abs().quantile(0.95) for f in F})


def main():
    R = pd.read_pickle(os.path.join(OUT, "scored_all.pkl"))
    R = R[R.in_scope].sort_values("t_start")
    thr = json.load(open("/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/v2_2_1/backend/models/pump_cycle/meta.json"))["thresholds"]
    R["alert_ae"] = R.score > R.group.map({k: v["alert"]["cycle"] for k, v in thr.items()})
    R["alert_z"] = R.zmax > R.group.map({k: v["alert"]["zmax"] for k, v in thr.items()})
    nz = noise(R)
    print("평소 흔들림 |Δz| p95 (4시간 창):", nz.round(2).to_dict())
    rows = []
    for eid, name, pump, rs, re_, es, ee, expect in EVENTS:
        for p, role in [(pump, "대상"), (PARTNER[pump], "짝")]:
            d = R[R.pump == p]
            b = d[(d.t_start >= rs) & (d.t_start < re_)]
            a = d[(d.t_start >= es) & (d.t_start < ee)]
            r = {"id": eid, "사건": name, "펌프": p, "역할": role, "기대": expect, "n전": len(b), "n후": len(a),
                 "K%": (a.K.median() / b.K.median() - 1) * 100, "FT/Hz%": (a.FT_Hz.median() / b.FT_Hz.median() - 1) * 100,
                 "PT전": b.PT.median(), "PT후": a.PT.median(),
                 "score전": b.score.median(), "score후": a.score.median(),
                 "알림%전": (b.level == "알림").mean() * 100, "알림%후": (a.level == "알림").mean() * 100,
                 "후 AE알림%": a.alert_ae.mean() * 100,
                 "후 수준알림%": a.alert_z.mean() * 100}
            for f in F:
                zb, za = b[f"zn_{f}"].median(), a[f"zn_{f}"].median()
                r[f"z전_{f}"], r[f"z후_{f}"], r[f"dz_{f}"], r[f"snr_{f}"] = zb, za, za - zb, abs(za - zb) / nz[f]
                r[f"loss전_{f}"], r[f"loss후_{f}"] = b[f"err_{f}"].median(), a[f"err_{f}"].median()
            rows.append(r)
    T = pd.DataFrame(rows)
    T.to_csv(os.path.join(OUT, "reaction_events.csv"), index=False, encoding="utf-8-sig")
    nz.to_csv(os.path.join(OUT, "noise_p95.csv"), encoding="utf-8-sig")
    pd.set_option("display.width", 300)
    show = T[["id", "사건", "펌프", "역할", "n전", "n후", "K%", "FT/Hz%"] + [f"dz_{f}" for f in F]].copy()
    show.columns = [KO.get(c[3:], c) if c.startswith("dz_") else c for c in show.columns]
    print("\n== Δz (사건 − 기준)"); print(show.round(2).to_string(index=False))
    s2 = T[["id", "펌프", "역할"] + [f"snr_{f}" for f in F]].copy()
    s2.columns = [KO.get(c[4:], c) if c.startswith("snr_") else c for c in s2.columns]
    print("\n== SNR = |Δz| ÷ 평소 흔들림 p95  (1 넘으면 평소보다 큼)"); print(s2.round(1).to_string(index=False))
    s3 = T[["id", "펌프", "역할", "score전", "score후", "알림%전", "알림%후", "후 AE알림%", "후 수준알림%"]]
    print("\n== 모델이 본 것"); print(s3.round(1).to_string(index=False))

if __name__ == "__main__":
    main()
