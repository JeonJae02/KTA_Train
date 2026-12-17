"""남은 피처 ① — 응답 시간(t_self) · 감속 반감(decel) · 압력 해제 반감(release)의 측정 잡음 분해 (원시 틱).

PLC FT 는 0.5초 펄스 계수 · 1초마다 갱신 → 기록에서 FT 값이 바뀌는 틱 = 갱신 순간.
사이클마다:
  phase_on  = 켜진 첫 틱 → 그 뒤 첫 FT 갱신까지 (0 ~ 1초)   — 측정 위상
  t_self    = 모델 정의: 켜진 첫 틱 기준, FT 가 안정 FT 의 95% 를 처음 넘는 시각(선형 보간)
  t_pt      = 같은 정의를 PT 로 (아날로그 — 갱신 위상 없음)
  phase_off = 마지막 켜짐 틱 → 그 뒤 첫 FT 갱신까지
  decel     = 꺼진 뒤 FT 가 (꺼질 때 FT ↔ 3초 뒤 바닥)의 절반을 지나는 시각
  release   = 같은 정의를 PT 로 (바닥 = 2 ~ 3초 중앙값)
예측: t_self · decel 의 사이클 간 흔들림 상당 부분이 phase 로 설명되고, PT 기반(t_pt · release)은 phase 와 무관.

    venv/bin/python model_review_1103/pump_check/feature_review/t4_timing.py → out/t4_timing.csv
"""
import os, numpy as np, pandas as pd
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
RAW = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103/cache/raw/pump"
DAYS = ["2026-10-22", "2026-10-29", "2026-11-12"]
PUMPS = [f"P{i}" for i in range(1, 8)] + [f"I{i}" for i in range(1, 8)]


def cross(t, v, level, rising=True):
    for k in range(1, len(v)):
        if (rising and v[k] >= level > v[k - 1]) or (not rising and v[k] <= level < v[k - 1]):
            return t[k - 1] + (level - v[k - 1]) / (v[k] - v[k - 1]) * (t[k] - t[k - 1])
    return np.nan


def main():
    rows = []
    for day in DAYS:
        d = pd.read_pickle(f"{RAW}/{day}.pkl.xz")
        ts = (d.index - d.index[0]).total_seconds().to_numpy()
        auto = d["Auto_Running_PL"].to_numpy(float)
        for p in PUMPS:
            bu = d[f"Pump_BuildUp_{p}"].to_numpy(float); hz = d[f"Hz_Out_{p}"].to_numpy(float)
            ft = d[f"Scale_Out___FT_{p}"].to_numpy(float); pt = d[f"Scale_Out___PT_{p}"].to_numpy(float)
            upd = np.r_[False, np.diff(ft) != 0]
            st = np.where(np.diff(bu) == 1)[0] + 1; en = np.where(np.diff(bu) == -1)[0] + 1
            k0 = 4 if p in ("P6", "I6") else 5
            for s in st:
                e = en[en > s]
                if not len(e):
                    continue
                e = e[0]
                if e - s < 10 or e + 8 >= len(ft) or auto[s:e].min() < 1 or len(np.unique(hz[s:e])) > 1 or (ft[s - 2:e + 8] > 10000).any() or (pt[s - 2:e + 8] > 1000).any():
                    continue
                t0 = ts[s]; tt = ts[s:e] - t0
                fs, ps = np.median(ft[s + k0:e]), np.median(pt[s + k0:e])
                u_on = np.where(upd[s:e])[0]
                if not len(u_on):
                    continue
                phase_on = tt[u_on[0]]
                t_self = cross(tt, ft[s:e], 0.95 * fs)
                p0 = pt[s - 1]
                t_pt = cross(tt, pt[s:e], p0 + 0.95 * (ps - p0))
                # 꺼진 뒤 (마지막 켜짐 틱 = e-1 기준)
                te = ts[e - 1]; dt = ts[e - 1:e + 8] - te
                fd, pd_ = ft[e - 1:e + 8], pt[e - 1:e + 8]
                ffl = np.median(fd[dt >= 3.0]) if (dt >= 3.0).any() else np.nan
                pfl = np.median(pd_[(dt >= 2) & (dt <= 3)]) if ((dt >= 2) & (dt <= 3)).any() else np.nan
                u_off = np.where(upd[e:e + 8])[0]
                phase_off = (ts[e + u_off[0]] - te) if len(u_off) else np.nan
                decel = cross(dt, fd, (fd[0] + ffl) / 2, rising=False)
                release = cross(dt, pd_, (pd_[0] + pfl) / 2, rising=False)
                rows.append({"pump": p, "day": day, "hz": hz[s], "phase_on": phase_on, "t_self": t_self, "t_pt": t_pt,
                             "phase_off": phase_off, "decel": decel, "release": release})
        print(day, flush=True)
    T = pd.DataFrame(rows); T.to_csv(os.path.join(OUT, "t4_timing.csv"), index=False, encoding="utf-8-sig")
    out = {}
    for p, g in T.groupby("pump"):
        g = g.dropna()
        r = {"사이클": len(g)}
        for v, ph in [("t_self", "phase_on"), ("t_pt", "phase_on"), ("decel", "phase_off"), ("release", "phase_off")]:
            # 같은 Hz 안에서 (레시피 효과 제거) 위상이 설명하는 분산
            x = g.copy(); x["y"] = x[v] - x.groupby("hz")[v].transform("median"); x["ph"] = x[ph] - x.groupby("hz")[ph].transform("median")
            r[f"{v} 중앙(초)"] = g[v].median(); r[f"{v} sd"] = x.y.std()
            r[f"{v} R²(위상)"] = np.corrcoef(x.ph, x.y)[0, 1] ** 2
            r[f"{v} 기울기"] = np.polyfit(x.ph, x.y, 1)[0]
        out[p] = r
    pd.set_option("display.width", 300)
    print(pd.DataFrame(out).T.round(2).to_string())

if __name__ == "__main__":
    main()
