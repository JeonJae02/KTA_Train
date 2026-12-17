"""실시간 피처 보정(backend pump_adjust.py) 계수 · 기준선 만들기 + 하네스와 같은지 확인.

    venv/bin/python model_review_1103/pump_check/stepwise/make_adjust.py verify
        하네스 S3A 와 같은 계수(S1 · S2 · S3 = 9월 학습셋, 통계 · 임계값 = 9월 + 10월 정상 날)로 out/assets_S3A/ 를 만들고,
        재생 사이클을 FeatureAdjuster 에 한 사이클씩 넣어 하네스 피처 · 경보와 같은지 본다.
    venv/bin/python model_review_1103/pump_check/stepwise/make_adjust.py draft
        out/cycles/ (replay_cycles.py) 전 기간으로 정상 날 초안 out/normal_days_draft.csv — 사람이 include 를 고친다
    venv/bin/python model_review_1103/pump_check/stepwise/make_adjust.py refine out/normal_days_draft.csv out/normal_days.csv
        맞춤 → 정상으로 넣은 날 중 보정 뒤 하루 중앙 zn 이 0.5(진단 증거 문턱) 이상인 날을 빼고 다시 맞춤 — 더 빠지는 날이 없을 때까지
    venv/bin/python model_review_1103/pump_check/stepwise/make_adjust.py build out/normal_days.csv out/assets_prod
        사람이 고른 정상 날로 S1 · S2 · S3 계수 + 통계 · 임계값을 전부 다시 맞추고, 기간 끝 보정 상태를 init 으로 넣는다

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


def build_coef(co1, co2, tab, hmed, init, hold=()):
    pumps = {}
    for p in h.ISO + h.POL:
        a, b = co1[p], co2[p]
        k = {"material": "ISO" if p in h.ISO else "POL", "c": float(a["c"]), "r": float(a["r"]), "H_med": hmed[p],
             "auto_adopt": p not in hold,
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


# --------------------------------------------------------------------------- #
# 운영 기준선 — 전 기간 사이클 표(out/cycles) + 사람이 고른 정상 날
# --------------------------------------------------------------------------- #
CYC = f"{h.OUT}/cycles"
MIN_DAY_AUTO = 100           # 자동 운전 사이클이 이보다 적은 날은 정상 날로 쓰지 않는다 (3일 규칙의 생산일 기준과 같게)
CALIB_EVERY = 5              # 정상 날 5일마다 하루는 임계값용(calib) — 통계는 안 씀 (9월 학습셋과 같은 방식)
#: 정상 날 초안에서 빼는 기간 (펌프, 시작, 끝, 이유) — 끝 포함 날짜. 사람이 보고 고친다
EXCLUDE = [
    ("P7", "2026-09-16", "2026-09-17", "P7 유량계 전조 · 고장"),
    ("I1", "2026-09-28", "2026-09-29", "I1 노즐 저항 증가 · 감소"),
    ("P2", "2026-10-05", "2026-10-16", "P2 10/5 보정 뒤 압력 상승 +5 ~ 15% (현장 B2)"),
    ("I7", "2026-09-10", "2026-09-23", "I7 저항 드리프트 (톱니)"),
    ("I7", "2026-10-05", "2026-10-08", "I7 저항 드리프트 재발"),
    ("I3", "2026-09-10", "2026-09-18", "I3 9/18 계단 전 (+5%)"),
    ("P2", "2026-10-17", "2026-12-31", "P2 배관 저항 증가 · 펌프 교체 뒤 (진행 중, 실제 이상)"),
    ("P6", "2026-11-10", "2026-12-31", "P6 11-10 계단(E13) 뒤 — 현장 B3 회신 전"),
]
JOURNAL_TO = pd.Timestamp("2026-11-16")      # 일지(02_전체업무.csv) 마지막 날
#: 사람이 '진행 중인 이상'으로 둔 펌프 — 실시간 계단 감지가 새 정상을 자동으로 받지 않는다 (사람이 기준선을 다시 맞출 때 정한다)
HOLD = sorted({p for p, a, b, _ in EXCLUDE if pd.Timestamp(b) >= pd.Timestamp("2026-12-31")})


def load_cycles():
    import glob, pickle
    parts = [pickle.load(open(f, "rb")) for f in sorted(glob.glob(f"{CYC}/*.pkl"))]
    df = pd.concat([p for p in parts if len(p)], ignore_index=True)
    df = df[df.FT.notna()].copy()
    df["t_start"] = pd.to_datetime(df.t_start)
    mat = {p: h.SET["materials"][h.SET["pumps"][p]["material"]]["type"] for p in h.SET["pumps"]}
    df["material"] = df.pump.map(mat)
    df["steady_src"] = df.steady_src.fillna("none"); df["n_hz_levels"] = df.n_hz_levels.fillna(1)
    df = h.add_group(df.drop(columns=["group"], errors="ignore"))
    df["day"] = (df.t_start - pd.Timedelta(hours=6)).dt.date          # 운영일 (06시 경계)
    return df.sort_values("t_start").reset_index(drop=True)


def draft():
    df = load_cycles()
    auto = df[df["mode"] == "자동 운전"]
    n = auto.groupby(["pump", "day"]).size().rename("n_auto").reset_index()
    jd = h.journal_pump_days()
    rows = []
    for r in n.itertuples(index=False):
        why = []
        if r.n_auto < MIN_DAY_AUTO:
            why.append(f"자동 운전 {r.n_auto}사이클 (< {MIN_DAY_AUTO})")
        if (r.pump, r.day) in jd:
            why.append("일지 그 헤드 작업 ±1일")
        for p, a, b, txt in EXCLUDE:
            if p == r.pump and pd.Timestamp(a).date() <= r.day <= pd.Timestamp(b).date():
                why.append(txt)
        note = "일지 없음 (11-17 ~) — 확인 필요" if pd.Timestamp(r.day) > JOURNAL_TO else ""
        rows.append({"pump": r.pump, "day": r.day, "n_auto": r.n_auto, "include": int(not why),
                     "reason": " / ".join(why), "note": note})
    D = pd.DataFrame(rows).sort_values(["pump", "day"])
    D.to_csv(f"{h.OUT}/normal_days_draft.csv", index=False, encoding="utf-8-sig")
    t = D.groupby("pump").agg(days=("day", "size"), normal=("include", "sum"))
    print(f"기간 {df.day.min()} ~ {df.day.max()} · 사이클 {len(df):,}")
    print(t.T.to_string())
    print("→", f"{h.OUT}/normal_days_draft.csv")


def fit_all(df, N, quiet=False):
    """df: load_cycles(), N: 정상 날 표(include 1 인 행). 반환 (coef, meta, a2(보정 뒤 사이클), adj, tab)."""
    t0 = time.time()
    df = df.copy()
    N = N[N.include.astype(int) == 1].sort_values(["pump", "day"]).copy()
    N["k"] = N.groupby("pump").cumcount()
    role_of = {(r.pump, r.day): ("calib" if r.k % CALIB_EVERY == CALIB_EVERY - 1 else "fit") for r in N.itertuples()}
    key = list(zip(df.pump, df.day))
    normal = np.array([k in role_of for k in key]) & (df["mode"] == "자동 운전").to_numpy()
    df["role"] = np.where(normal, [role_of.get(k, "eval") for k in key], "eval")
    df["excluded"] = ~normal
    if not quiet:
        print(f"사이클 {len(df):,} · 정상 {normal.sum():,} (fit {int((df.role == 'fit').sum()):,}) ({time.time() - t0:.0f}s)", flush=True)
    # S1 → S2 계수 (학습 = fit)
    df["H"] = h.heat_state(df)
    co1 = h.fit_s1(df)
    co2 = h.fit_s2(h.apply_s1(df, co1))
    hmed = heat_med(df)
    # S2 의 두 값은 뜻이 다르다
    #   계단 감지 문턱 thr  = 한 수준 안 잡음보다 커야 한다 → 정상 날마다 하루 안 폭(99.75 − 0.25 분위의 절반)의 중앙값 ÷ 2
    #                         (전 기간 분포로 재면 노즐 조정 수준이 섞여 부푼다: I6 7 → 24%. 하루 안 폭은 9월 값과 같다: I1 7.7 · I5 10.1)
    #   새 정상 받는 범위 p0_half = 같은 하루 안 폭 (전 기간 분포로 재면 다시 부푼다: I6 48% · P2 17% → P2 를 +16% 에서 흡수)
    #   사람이 '진행 중인 이상'으로 둔 펌프(EXCLUDE 끝이 데이터 끝 뒤)는 auto_adopt = False — 계단을 받지 않고 경보로 남긴다
    d1 = h.apply_s1(df[(df.role == "fit") & df.P0.notna()], co1)
    for p in co2:
        d = d1[d1.pump == p]
        y = 100 * np.log((d.P0 - co2[p]["c"]).clip(lower=0.5))
        daily = y.groupby(d.day).agg(lambda v: (np.percentile(v, 99.75) - np.percentile(v, 0.25)) / 2 if len(v) >= MIN_DAY_AUTO else np.nan).dropna()
        if len(daily) >= 3:
            co2[p]["p0_half"] = float(daily.median()); co2[p]["thr"] = co2[p]["p0_half"] / 2
    # 보정기 1차(레시피 표 없이) → S3 표 → 2차 → 기간 끝 상태
    a1 = run_adjuster(FeatureAdjuster(build_coef(co1, co2, {}, hmed, {}, HOLD)), df)
    tab = h.fit_s3(a1)
    adj = FeatureAdjuster(build_coef(co1, co2, tab, hmed, {}, HOLD))
    adj.log = __import__("collections").deque()            # 빌드에선 계단 기록을 전부 남긴다 (실시간은 최근 200개)
    a2 = run_adjuster(adj, df)
    base_meta = json.load(open(f"{ASSET_SRC}/meta.json"))
    meta = h.make_meta(a2, base_meta, True)
    nd = N.groupby("pump").day.nunique().to_dict()
    meta["baseline_build"] = {"created": pd.Timestamp.now().isoformat(timespec="seconds"),
                              "period": [str(df.day.min()), str(df.day.max())], "normal_days": nd,
                              "n_fit": int((a2.role == "fit").sum())}
    coef = build_coef(co1, co2, tab, hmed, adj.dump(), HOLD)
    meta["baseline_build"]["s2_half"] = {p: co2[p]["thr"] * 2 for p in co2}
    meta["baseline_build"]["s2_adopt_half"] = {p: co2[p]["p0_half"] for p in co2}
    if not quiet:
        print(f"맞춤 끝 ({time.time() - t0:.0f}s) · S3 표 {len(tab)}칸", flush=True)
    return coef, meta, a2, adj, tab


REFINE_Z = 0.5               # 하루 중앙 zn 이 이 이상이면(진단 규칙의 증거 문턱 E 와 같음) 그날 수준은 정상이 아니다
REFINE_FEATS = ["pump_resid", "r_phys", "P0"]
REFINE_MAX = 5


def day_levels(a2, meta, N):
    """정상으로 넣은 (펌프, 날)마다 보정 뒤 피처의 하루 중앙 zn."""
    inc = set(zip(N[N.include == 1].pump, N[N.include == 1].day))
    x = a2[(a2["mode"] == "자동 운전") & np.array([k in inc for k in zip(a2.pump, a2.day)])]
    s = h.CycleScorer(h._model(), meta).score(x.copy())
    s = s[s.group.isin(meta["stats"])]
    return s.groupby(["pump", "day"])[[f"zn_{f}" for f in REFINE_FEATS]].median()


def refine(normal_csv, out_csv):
    """정상 날 → 맞춤 → 하루 중앙 zn ≥ REFINE_Z 인 날 빼기 → 다시 맞춤 … 더 빠지는 날이 없을 때까지."""
    df = load_cycles()
    N = pd.read_csv(normal_csv); N["day"] = pd.to_datetime(N.day).dt.date
    N["reason"] = N.reason.fillna("")
    for it in range(1, REFINE_MAX + 1):
        t0 = time.time()
        coef, meta, a2, adj, tab = fit_all(df, N, quiet=True)
        if it == 1:
            print("  S2 계단 문턱(%):", {p: round(v / 2, 1) for p, v in meta["baseline_build"]["s2_half"].items()}, flush=True)
        z = day_levels(a2, meta, N)
        out = []
        for (p, d), r in z.iterrows():
            big = [(f, r[f"zn_{f}"]) for f in REFINE_FEATS if abs(r[f"zn_{f}"]) >= REFINE_Z]
            if big:
                out.append((p, d, " · ".join(f"{f} {v:+.2f}" for f, v in big)))
        print(f"[{it}] 정상 {int(N.include.sum())} (펌프 × 날) → 수준 벗어남 {len(out)}: "
              + ", ".join(f"{p} {str(d)[5:]}" for p, d, _ in out[:40]) + f" ({time.time() - t0:.0f}s)", flush=True)
        if not out:
            break
        for p, d, why in out:
            m = (N.pump == p) & (N.day == d)
            N.loc[m, "include"] = 0
            N.loc[m, "reason"] = (N.loc[m, "reason"] + " / " if N.loc[m, "reason"].iloc[0] else "") + f"[{it}차] 하루 중앙 zn {why}"
    N.to_csv(out_csv, index=False, encoding="utf-8-sig")
    print("정상 날(펌프별):", N.groupby("pump").include.sum().to_dict(), "→", out_csv)


def build(normal_csv, out_dir):
    t0 = time.time()
    df = load_cycles()
    N = pd.read_csv(normal_csv)
    N["day"] = pd.to_datetime(N.day).dt.date
    coef, meta, a2, adj, tab = fit_all(df, N)
    meta["baseline_build"]["normal_csv"] = os.path.basename(normal_csv)
    nd = meta["baseline_build"]["normal_days"]
    write_assets(out_dir, coef, meta)
    base_meta = json.load(open(f"{ASSET_SRC}/meta.json"))
    lost = sorted(set(base_meta["stats"]) - set(meta["stats"]))
    print(f"자산 → {out_dir} ({time.time() - t0:.0f}s)")
    print("정상 날(펌프별):", nd)
    print("통계 묶음:", len(meta["stats"]), "(운영", len(base_meta["stats"]), ") · 빠진 묶음:", lost)
    print("기간 끝 기준 (P0 %, r %):", {p: tuple(round(x, 1) for x in s["off"]) for p, s in coef["init"].items() if any(s["off"])})
    lg = pd.DataFrame(list(adj.log))
    if len(lg):
        print("계단:", len(lg), "새 정상", int(lg.adopt.sum()))
        lg.to_csv(f"{out_dir}/steps.csv", index=False, encoding="utf-8-sig")
    print("계단 문턱 / 새 정상 범위 (P0 %):", {p: (round(k["thr"], 1), round(k["p0_half"], 1)) for p, k in coef["pumps"].items()})
    # 같은 기간 재생 (학습에 쓴 기간이라 참고용)
    a2["hold"] = False
    s, A_, L = h.rejudge(a2, meta, "build")
    print(f"재생 경보 (학습 기간 안, 참고): {len(A_)}", A_.pump.value_counts().to_dict() if len(A_) else {})
    A_.to_pickle(f"{out_dir}/replay_alerts.pkl")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "verify"
    {"verify": verify, "draft": draft, "build": lambda: build(sys.argv[2], sys.argv[3]),
     "refine": lambda: refine(sys.argv[2], sys.argv[3])}[cmd]()
