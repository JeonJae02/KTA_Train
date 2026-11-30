"""실시간 피처 보정(backend pump_adjust.py) 계수 · 기준선 만들기 + 하네스와 같은지 확인.

    venv/bin/python model_review_1103/pump_check/stepwise/make_adjust.py verify
        하네스 S3A 와 같은 계수(S1 · S2 · S3 = 9월 학습셋, 통계 · 임계값 = 9월 + 10월 정상 날)로 out/assets_S3A/ 를 만들고,
        재생 사이클을 FeatureAdjuster 에 한 사이클씩 넣어 하네스 피처 · 경보와 같은지 본다.

산출 폴더 = CycleScorer.load · FeatureAdjuster.load 가 읽는 자산 폴더: meta.json (통계 · 임계값), model.pt (AE, 그대로 복사), adjust.json.
"""
import json, os, shutil, sys, time
import numpy as np, pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from contextlib import redirect_stdout
from io import StringIO
with redirect_stdout(StringIO()):
    import harness as h
from tools_yeji.pump_models.pump_adjust import FeatureAdjuster, TAU_SEC  # noqa: E402  (harness 가 backend 경로를 잡는다)

ASSET_SRC = f"{h.ROOT}/backend/models/pump_cycle"


def heat_med(df):
    """harness.heat_state 와 같은 누적에서, 펌프별 h(> 0) 중앙값."""
    out = {}
    for p, d in df.groupby("pump"):
        d = d.sort_values("t_start")
        q = (np.clip(d.PT - h.A.loc[p, "정압 c"], 0, None) * d.FT * d.duration_sec).fillna(0).to_numpy()
        t = (d.t_start - pd.Timestamp("2026-09-01")).dt.total_seconds().to_numpy()
        hh = np.zeros(len(d)); acc = 0.0
        for k in range(len(d)):
            if k:
                acc *= np.exp(-(t[k] - t[k - 1]) / TAU_SEC)
            hh[k] = acc / TAU_SEC; acc += q[k]
        out[p] = float(np.median(hh[hh > 0])) if (hh > 0).any() else 1.0
    return out


def build_coef(co1, co2, tab, hmed, init):
    pumps = {}
    for p in h.ISO + h.POL:
        a, b = co1[p], co2[p]
        k = {"material": "ISO" if p in h.ISO else "POL", "c": float(a["c"]), "r": float(a["r"]), "H_med": hmed[p],
             "ref_p0": b["ref_p0"], "p0_half": b["p0_half"], "thr": b["thr"],
             "ref_r": {str(float(sv)): float(v) for sv, v in b["ref_r"].items()}, "ref_r_all": b["ref_r_all"]}
        if p in h.ISO:
            k.update({"leak": [float(x) for x in a["leak"]], "K": float(a["K"])})
        else:
            k.update({"pt_coef": [float(x) for x in a["pt_coef"]], "keep_mu": bool(a["keep_mu"]), "beta_r": a["beta_r"],
                      "beta_p0": a["beta_p0"], "beta_t": a["beta_t"], "T0": a["T0"]})
        pumps[p] = k
    s3 = {}
    for (p, g, sv), off in tab.items():
        s3.setdefault(p, []).append([g, float(sv), float(off)])
    return {"created": pd.Timestamp.now().isoformat(timespec="seconds"), "pumps": pumps, "s3": s3, "init": init}


def write_assets(out_dir, coef, meta):
    os.makedirs(out_dir, exist_ok=True)
    json.dump(coef, open(f"{out_dir}/adjust.json", "w"), ensure_ascii=False, indent=1)
    json.dump(meta, open(f"{out_dir}/meta.json", "w"), ensure_ascii=False, indent=1, default=float)
    shutil.copy(f"{ASSET_SRC}/model.pt", f"{out_dir}/model.pt")


def run_adjuster(adj, rp):
    """재생 사이클(모든 모드)을 시간순으로 넣어 고친 피처를 돌려준다."""
    rows = rp.sort_values("t_start")
    cols = ["pump_resid", "r_phys", "P0"]
    out = np.full((len(rows), 3), np.nan)
    recs = rows.to_dict("records")
    for i, r in enumerate(recs):
        c = adj.apply(r["pump"], r, r["mode"] == "자동 운전")
        out[i] = [c[x] for x in cols]
    res = rows.copy()
    res[cols] = out
    return res


def verify():
    t0 = time.time()
    ds, rp = h.load_data()
    base_meta = json.load(open(f"{ASSET_SRC}/meta.json"))
    ds["H"] = h.heat_state(ds); rp["H"] = h.heat_state(rp)
    # --- 하네스 S3A 와 같은 순서 ---
    co1 = h.fit_s1(ds)
    d_ds, d_rp = h.apply_s1(ds, co1), h.apply_s1(rp, co1)
    co2 = h.fit_s2(d_ds); fin = {}
    d_ds, _ = h.apply_s2(d_ds.sort_values("t_start"), co2, auto_only=False, final=fin)
    d_rp, _ = h.apply_s2(d_rp, co2, init=fin)
    tab = h.fit_s3(d_ds)
    d_ds, d_rp = h.apply_s3(d_ds, tab, False), h.apply_s3(d_rp, tab, False)
    d_ds, info = h.extend_baseline(d_ds, d_rp, pd.read_pickle(f"{h.OUT}/S3_alerts.pkl"))
    meta = h.make_meta(d_ds, base_meta, True)
    print(f"하네스 S3A 준비 ({time.time() - t0:.0f}s)", flush=True)
    # --- 자산 ---
    t_last = ds[ds.role == "fit"].groupby("pump").t_start.max()
    init = {p: {"acc": 0.0, "t": None, "off": list(fin.get(p, (0.0, 0.0))), "t_auto": str(t_last[p]), "steps": None}
            for p in h.ISO + h.POL}
    coef = build_coef(co1, co2, tab, heat_med(rp), init)
    out_dir = f"{h.OUT}/assets_S3A"
    write_assets(out_dir, coef, meta)
    # --- 실시간 보정기로 한 사이클씩 ---
    adj = FeatureAdjuster.load(out_dir)
    a_rp = run_adjuster(adj, rp)
    print(f"보정기 통과 ({time.time() - t0:.0f}s)", flush=True)
    ref = d_rp.loc[a_rp.index]
    for c in ["pump_resid", "r_phys", "P0"]:
        x, y = a_rp[c].to_numpy(float), ref[c].to_numpy(float)
        ok = np.isfinite(x) & np.isfinite(y)
        rel = np.abs(x - y)[ok] / np.maximum(np.abs(y[ok]), 1e-9)
        bad = rel > 1e-6
        print(f"  {c}: 비교 {ok.sum():,} · 다름(상대 > 1e-6) {int(bad.sum()):,} · 최대 {rel.max():.2e} · NaN 불일치 {int((np.isfinite(x) != np.isfinite(y)).sum())}")
        if bad.any():
            print(a_rp.loc[a_rp.index[ok][bad], ["pump", "t_start", "mode"]].assign(mine=x[ok][bad], harness=y[ok][bad]).groupby("pump").size().to_dict())
    # --- 경보 ---
    a_rp["hold"] = False
    s, A_, L = h.rejudge(a_rp, meta, "adjust_S3A")
    nov = pd.Timestamp("2026-11-01 06:00")
    print(f"경보: 전 기간 {len(A_)} · 11월 {int((A_.t >= nov).sum())} (하네스 S3A: 26 · 12)", A_.pump.value_counts().to_dict())
    json.dump(list(adj.log), open(f"{out_dir}/steps_replay.json", "w"), ensure_ascii=False, indent=1, default=str)


if __name__ == "__main__":
    {"verify": verify}[sys.argv[1] if len(sys.argv) > 1 else "verify"]()
