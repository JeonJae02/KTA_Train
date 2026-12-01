"""펌프 모델 단계별 재생 하네스 — 피처를 고쳐 다시 채점하고, 판정 · 진단 · 3일 연속 규칙을 그대로 태워 경보를 센다.

원시 틱을 다시 돌리지 않는다. 스로틀 재생(`pump_check/throttle/out/throttle_*.pkl`, 10-15 ~ 11-22, 엣지 입력)에 저장된
사이클 피처를 고치고, 판정 코드는 최신 `backend/tools_yeji/pump_models`(PersistFilter 포함)를 그대로 쓴다.
변형마다 표준화 통계(fit_stats)와 임계값(compute_thresholds)은 학습 데이터셋(`cache/pump_dataset`, 9월)으로 다시 잡는다.
보정 계수도 전부 학습 데이터(role=fit)로만 맞춘다 — 평가 기간 정보가 새지 않게.
AE 가중치는 그대로다.

    venv/bin/python model_review_1103/pump_check/stepwise/harness.py S0 S1
"""
import glob, importlib.util, json, os, pickle, sys, time
from contextlib import redirect_stdout
from io import StringIO
import numpy as np, pandas as pd

ROOT = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103"
HDI = "/Users/jeonjae/Desktop/KTA/DB_Log/HDI_MODEL"
OUT = os.path.join(ROOT, "pump_check/stepwise/out")
FR = os.path.join(ROOT, "pump_check/feature_review/out")
sys.path.insert(0, ROOT)
from review_lib import backend  # noqa: E402
backend.use("v2.1")             # model_review_1103/backend — PersistFilter 가 들어간 최신 펌프 코드
with redirect_stdout(StringIO()):
    from tools_yeji.pump_models.pump_judge import CycleScorer, WindowTracker, FEATURES, add_group, add_levels  # noqa: E402
    from tools_yeji.pump_models.pump_diagnose import PumpDiagnoser  # noqa: E402
    from tools_yeji.pump_models.pump_persist import op_day  # noqa: E402


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path); m = importlib.util.module_from_spec(spec)
    sys.path.insert(0, os.path.dirname(path)); spec.loader.exec_module(m); return m


cae = _load("cae_model", f"{HDI}/cycle_ae/model.py")
cal = _load("cae_calibrate", f"{HDI}/cycle_ae/calibrate.py")
BASE = f"{ROOT}/v2_2_1/backend/models/pump_cycle/baseline"
SET = json.load(open(f"{ROOT}/v2_2_1/backend/models/pump_cycle/pump_settings.json"))
A = pd.read_csv(f"{FR}/a_identify.csv").set_index("펌프")
ROLL = 10
TAU_MIN = 10.0
ISO = [f"I{i}" for i in range(1, 8)]; POL = [f"P{i}" for i in range(1, 8)]


# --------------------------------------------------------------------------- #
# 데이터
# --------------------------------------------------------------------------- #
def load_data():
    ds = pd.read_pickle("/Users/jeonjae/Desktop/KTA/DB_Log/cache/pump_dataset/cycles.pkl.xz")
    ds["FT_Hz"] = ds.FT / ds.Hz
    parts = []
    for f in sorted(glob.glob(f"{ROOT}/pump_check/throttle/out/throttle_*.pkl")):
        c = pickle.load(open(f, "rb"))["cycles"]
        if "mode" in c:
            parts.append(c)
    rp = pd.concat(parts, ignore_index=True)
    rp = rp[rp.FT.notna()].copy()
    dmed = rp.groupby("pump").duration_sec.median()
    ds["duration_sec"] = ds.pump.map(dmed)          # 학습셋엔 사이클 길이가 없음 → 펌프별 재생 중앙값 (열 상태 근사용)
    mat = {p: SET["materials"][SET["pumps"][p]["material"]]["type"] for p in SET["pumps"]}
    for d in (ds, rp):
        d["material"] = d.pump.map(mat)
        d["t_start"] = pd.to_datetime(d.t_start)
    rp["steady_src"] = rp.steady_src.fillna("none"); rp["n_hz_levels"] = rp.n_hz_levels.fillna(1)
    rp = add_group(rp.drop(columns=["group"], errors="ignore"))
    return ds.sort_values("t_start").reset_index(drop=True), rp.sort_values("t_start").reset_index(drop=True)


# --------------------------------------------------------------------------- #
# 변형 +K — P0 → 순환 저항 K0 (P-09): P0 를 9월 순환 유량 기준으로 환산
# --------------------------------------------------------------------------- #
K0_WIN = "30min"


def ft0_series():
    """사이클 직전 순환 유량 FT0 (9월: out/ft0_sept.pkl, 재생: feature_review/out/t3_k0.pkl) → 펌프별 뒤쪽 30분 이동 중앙값(인과적)."""
    F = pd.concat([pd.read_pickle(f"{OUT}/ft0_sept.pkl")[["pump", "t", "FT0"]],
                   pd.read_pickle(f"{FR}/t3_k0.pkl")[["pump", "t", "FT0"]]])
    F["t"] = F.t.astype("datetime64[ns]")
    F = F.sort_values(["pump", "t"]).drop_duplicates(["pump", "t"])
    F["FT0r"] = F.groupby("pump", group_keys=False).apply(lambda d: d.set_index("t").FT0.rolling(K0_WIN, min_periods=5).median().set_axis(d.index))
    return F.dropna(subset=["FT0r"]).sort_values("t")[["pump", "t", "FT0r"]]


def attach_ft0(df, F):
    d = df[["pump", "t_start"]].copy(); d["t_start"] = d.t_start.astype("datetime64[ns]"); d["_i"] = df.index
    m = pd.merge_asof(d.sort_values("t_start"), F, left_on="t_start", right_on="t", by="pump", direction="backward", tolerance=pd.Timedelta("2h"))
    return m.set_index("_i").FT0r.reindex(df.index)


def fit_k0(ds):
    """기준 순환 유량 = 학습 데이터(role=fit)의 펌프별 FT0 중앙값."""
    f = ds[(ds.role == "fit") & ds.FT0r.notna()]
    return f.groupby("pump").FT0r.median().to_dict()


def apply_k0(df, ref, pol_only=False):
    """P0 ← c + (P0 − c)·(FT0_ref / FT0)^n  (ISO n = 2 오리피스, POL n = 1 층류). FT0 가 없으면 그대로.
    pol_only: ISO 는 그대로 둔다 (ISO 순환 유량 펄스 해상도 ≈ 0.9% → 제곱하면 1.8% 잡음)."""
    df = df.copy()
    n = np.where(df.pump.str[0] == "I", 0.0 if pol_only else 2.0, 1.0)
    ratio = (df.pump.map(ref) / df.FT0r).clip(0.8, 1.25).fillna(1.0)
    c = df.pump.map(A["정압 c"])
    df["P0"] = c + (df.P0 - c).clip(lower=0.5) * ratio ** n
    return df


# --------------------------------------------------------------------------- #
# 열 상태 · 날 고정효과 회귀 (feature_review/thermal.py 와 같은 정의)
# --------------------------------------------------------------------------- #
def heat_state(df, tau_min=TAU_MIN):
    """같은 df 의 모든 사이클(모드 무관)을 발열 사건으로 보고, 각 사이클 직전까지의 열 상태 H (펌프별 중앙값 = 1)."""
    H = pd.Series(np.nan, index=df.index)
    tau = tau_min * 60.0
    for p, d in df.groupby("pump"):
        d = d.sort_values("t_start")
        q = (np.clip(d.PT - A.loc[p, "정압 c"], 0, None) * d.FT * d.duration_sec).fillna(0).to_numpy()
        t = (d.t_start - pd.Timestamp("2026-09-01")).dt.total_seconds().to_numpy()
        h = np.zeros(len(d)); acc = 0.0
        for k in range(len(d)):
            if k:
                acc *= np.exp(-(t[k] - t[k - 1]) / tau)
            h[k] = acc / tau          # 이 사이클 직전까지
            acc += q[k]
        med = np.median(h[h > 0]) if (h > 0).any() else 1.0
        H.loc[d.index] = h / med
    return H


def fe_fit(y, X, g):
    yd = y - y.groupby(g).transform("mean"); Xd = X - X.groupby(g).transform("mean")
    return np.linalg.lstsq(Xd.to_numpy(float), yd.to_numpy(float), rcond=None)[0]


def trimmed_lstsq(X, y):
    ok = np.isfinite(X).all(1) & np.isfinite(y)
    for _ in range(3):
        c = np.linalg.lstsq(X[ok], y[ok], rcond=None)[0]
        e = y - X @ c; mad = np.median(np.abs(e[ok] - np.median(e[ok])))
        ok = ok & (np.abs(e) < 3 * 1.4826 * mad)
    return c


# --------------------------------------------------------------------------- #
# 변형 S1 — 온도 보정 (P-07 · P-14 · P-13 · P-15)
# --------------------------------------------------------------------------- #
def fit_s1(ds):
    """학습 데이터(role=fit)로 S1 계수를 맞춘다."""
    co = {}
    fit = ds[ds.role == "fit"]
    for p in ISO:
        b = json.load(open(f"{BASE}/{p}.json")); d = fit[fit.pump == p]; c = A.loc[p, "정압 c"]
        a_ = trimmed_lstsq(np.column_stack([np.ones(len(d)), (d.PT / d.Hz * 1000).to_numpy()]), d.FT_Hz.to_numpy())
        fte = d.Hz * b["r"]
        co[p] = {"leak": a_.tolist(), "K": float(((d.PT - c) / fte ** 2).median()), "r": b["r"], "c": c}
    for p in POL:
        b = json.load(open(f"{BASE}/{p}.json")); d = fit[fit.pump == p].copy(); c = A.loc[p, "정압 c"]
        c0, R, K0 = b["pt_coef"]
        keep_mu = p in ("P1", "P5")                    # 탱크 온도 센서가 자기 경로에 있는 펌프만 μ 유지 (P-15)
        fte = d.Hz * b["r"]
        rb = d.r_phys if keep_mu else d.PT / (c0 + R * fte + K0 * fte ** 2)
        g = d.day
        br = fe_fit(np.log(rb) * 100, d[["H"]], g)[0]
        y0 = np.log((d.P0 - c).clip(lower=0.5)) * 100
        if keep_mu:
            bp, bt = fe_fit(y0, d[["H", "T_C"]], g)
        else:
            bp, bt = fe_fit(y0, d[["H"]], g)[0], 0.0
        co[p] = {"keep_mu": keep_mu, "pt_coef": [c0, R, K0], "r": b["r"], "c": c,
                 "beta_r": min(float(br), 0.0), "beta_p0": min(float(bp), 0.0), "beta_t": min(float(bt), 0.0),
                 "T0": float(d.T_C.median())}
    return co


def apply_s1(df, co):
    df = df.copy()
    for p in ISO:
        m = df.pump == p; d = df[m]; k = co[p]
        a_, b_ = k["leak"]
        df.loc[m, "pump_resid"] = (d.FT_Hz / (a_ + b_ * (d.PT / d.Hz * 1000)) - 1) * 100
        fte = d.Hz * k["r"]
        df.loc[m, "r_phys"] = d.PT / (k["c"] + k["K"] * fte ** 2)
    for p in POL:
        m = df.pump == p; d = df[m]; k = co[p]
        c0, R, K0 = k["pt_coef"]; fte = d.Hz * k["r"]
        rb = d.r_phys if k["keep_mu"] else d.PT / (c0 + R * fte + K0 * fte ** 2)
        df.loc[m, "r_phys"] = rb * np.exp(-k["beta_r"] * (d.H - 1) / 100)
        adj = k["beta_p0"] * (d.H - 1) + k["beta_t"] * (d.T_C - k["T0"])
        df.loc[m, "P0"] = k["c"] + (d.P0 - k["c"]) * np.exp(-adj / 100)
    return df


# --------------------------------------------------------------------------- #
# 변형 S2 — 계단 뒤 새 정상 (P-05 · P-10)
# --------------------------------------------------------------------------- #
STEP_W = 30          # 앞 · 뒤 비교 창 (자동 운전 사이클 수)


def _sv(df):
    return (df.Hz / df.Hz_SV).round(-1)


def split_stat(y, W=STEP_W):
    """각 n(= 지금까지 본 사이클 수)에서 분할점 s = n − W 의 앞 W · 뒤 W 중앙값 차이와 두 창의 IQR. 인과적(n 시점에 알 수 있는 값만)."""
    n = len(y); d = np.full(n, np.nan); sp = np.full(n, np.nan)
    if n < 2 * W:
        return d, sp
    from numpy.lib.stride_tricks import sliding_window_view as swv
    win = swv(y, W)                                    # win[k] = y[k:k+W]
    med = np.median(win, 1); q = np.percentile(win, [25, 75], axis=1); iqr = q[1] - q[0]
    # n 번째(0-기준 n-1 까지 봄) → 뒤 창 = win[n-W], 앞 창 = win[n-2W]
    idx = np.arange(2 * W, n + 1)
    d[idx - 1] = med[idx - W] - med[idx - 2 * W]
    sp[idx - 1] = np.maximum(iqr[idx - W], iqr[idx - 2 * W])
    return d, sp


Z_STEP = 5.0        # 앞뒤 중앙값 차이 ÷ 표준오차


def detect_steps(t, y, thr, W=STEP_W):
    """순환 압력 y(= 100·ln(P0 − c))의 계단을 사이클 순서대로 찾는다(인과적).
    후보: |앞 W 중앙값 − 뒤 W 중앙값| ≥ thr(모델 기준: P0 정상 한계 반폭의 절반)이고
          차이 ÷ 표준오차 ≥ Z_STEP(통계 기준; 중앙값 SE ≈ 1.25·σ/√W, σ = IQR/1.349).
    후보가 서면 |차이|가 더 커지는 동안 따라가고, 10사이클 동안 안 커지면 그 최대 분할점을 계단으로 본다(창이 섞이지 않게).
    그때 최근 10사이클 중앙값도 새 수준 쪽에 있어야 확정한다(잠깐 튀고 돌아온 것은 버림).
    반환: [(확정 위치 n, 계단 위치 s, 차이 d)]"""
    d, sp = split_stat(y, W)
    se = 1.25 * np.sqrt(2.0 / W) * (sp / 1.349)
    out = []; seg = 0; best = None
    for n in range(2 * W - 1, len(y)):
        s = n + 1 - W
        ok = s - W >= seg and np.isfinite(d[n]) and abs(d[n]) >= thr and abs(d[n]) >= Z_STEP * max(se[n], 1e-6)
        if best is not None:
            if ok and np.sign(d[n]) == np.sign(best[2]) and abs(d[n]) > abs(best[2]):
                best = (n, s, d[n])
            elif n - best[0] >= 10:
                bs = best[1]; before = np.median(y[bs - W:bs])
                now = np.median(y[n - 9:n + 1]) - before
                if np.sign(now) == np.sign(best[2]) and abs(now) >= thr:
                    out.append((n, bs, best[2])); seg = bs         # 다음 계단은 앞 창이 이 계단 뒤로 다 들어온 뒤부터
                best = None
            continue
        if ok:
            best = (n, s, d[n])
    return out


def fit_s2(ds):
    """학습 데이터(role=fit, S1 적용 뒤)로 펌프별 기준 수준과 계단 문턱을 잡는다."""
    co = {}
    fit = ds[(ds.role == "fit") & ds.P0.notna()].sort_values("t_start")
    for p in ISO + POL:
        d = fit[fit.pump == p]; c = A.loc[p, "정압 c"]
        y = 100 * np.log((d.P0 - c).clip(lower=0.5)).to_numpy()
        half = float((np.percentile(y, 99.75) - np.percentile(y, 0.25)) / 2)   # P0 정상 한계 반폭(%) ≈ zn ±1
        sv = _sv(d)
        lr = 100 * np.log(d.r_phys)
        co[p] = {"c": c, "ref_p0": float(np.median(y)), "p0_half": half, "thr": half / 2,
                 "ref_r": lr.groupby(sv).median().to_dict(), "ref_r_all": float(lr.median())}
    return co


def apply_s2(df, co, auto_only=True, init=None, final=None):
    """계단을 찾아, 확정 시점부터 그 펌프의 P0 · r_phys를 9월 기준 수준으로 다시 맞춘다(인과적). 반환: (df, 계단표).
    새 수준이 정상 한계 안(|P0 수준 − 9월 기준| ≤ P0 정상 반폭)일 때만 새 정상으로 받아들인다(노즐 조정 · 조치 뒤 복구).
    한계 밖이면 기준을 그대로 둔다 — 계단이 있어도 이상한 수준은 계속 경보 대상(P-10 '허용 범위 밖 수준')."""
    df = df.copy(); steps = []
    for p in ISO + POL:
        k = co[p]
        m = (df.pump == p) & df.P0.notna() & np.isfinite(df.r_phys)
        if auto_only and "mode" in df:
            m &= df["mode"] == "자동 운전"
        d = df[m].sort_values("t_start")
        if len(d) < 2 * STEP_W:
            continue
        y = 100 * np.log((d.P0 - k["c"]).clip(lower=0.5)).to_numpy()
        sv = _sv(d).to_numpy()
        lr = 100 * np.log(d.r_phys).to_numpy()
        ref_r = np.array([k["ref_r"].get(v, k["ref_r_all"]) for v in sv])
        o0 = (init or {}).get(p, (0.0, 0.0))            # 앞 구간(학습셋)에서 이어받은 기준 — 운영에선 끊기지 않는다
        off_p = np.full(len(d), o0[0]); off_r = np.full(len(d), o0[1])
        if init is not None:
            # 앞 구간과 사이에 기록이 빈 기간이 있으면, 그 사이 계단을 못 봤을 수 있다 → 처음 W사이클 수준으로 같은 규칙을 적용
            W = STEP_W; lv0 = np.median(y[:W]) - k["ref_p0"]
            if abs(lv0 - o0[0]) >= k["thr"]:
                r0 = float(np.median(lr[:W] - ref_r[:W])); adopt = abs(lv0) <= k["p0_half"]
                if adopt:
                    off_p[W:] = lv0; off_r[W:] = r0
                steps.append({"pump": p, "t_step": d.t_start.iloc[0], "t_confirm": d.t_start.iloc[W - 1], "d_pct": lv0 - o0[0],
                              "level_p0_vs_ref": lv0, "level_r_vs_ref": r0, "adopt": adopt, "gap": True})
        for n, s, dd in detect_steps(d.t_start.to_numpy(), y, k["thr"]):
            op = np.median(y[s:n + 1]) - k["ref_p0"]
            orr = np.median(lr[s:n + 1] - ref_r[s:n + 1])
            adopt = abs(op) <= k["p0_half"]
            if adopt:
                off_p[n + 1:] = op; off_r[n + 1:] = orr
            steps.append({"pump": p, "t_step": d.t_start.iloc[s], "t_confirm": d.t_start.iloc[n], "d_pct": dd,
                          "level_p0_vs_ref": op, "level_r_vs_ref": orr, "adopt": adopt})
        if final is not None:
            final[p] = (float(off_p[-1]), float(off_r[-1]))
        idx = d.index
        df.loc[idx, "P0"] = k["c"] + (d.P0 - k["c"]).clip(lower=0.5) * np.exp(-off_p / 100)
        df.loc[idx, "r_phys"] = d.r_phys * np.exp(-off_r / 100)
    return df, pd.DataFrame(steps)


# --------------------------------------------------------------------------- #
# 변형 S3 — 레시피(SV)별 고정 치우침 표 (P-11)
# --------------------------------------------------------------------------- #
S3_MIN_N = 50


def fit_s3(ds):
    """학습 데이터(role=fit, S1 · S2 적용 뒤)로 (펌프, 묶음, SV)별 ln r_phys 치우침 = SV 중앙값 − 묶음 중앙값 (%)."""
    fit = ds[ds.role == "fit"].copy(); fit["SV"] = _sv(fit); fit["lr"] = 100 * np.log(fit.r_phys)
    tab = {}
    for (p, g), d in fit.groupby(["pump", "group"]):
        gm = d.lr.median(); t = d.groupby("SV").lr.agg(["median", "size"])
        for sv, x in t[t["size"] >= S3_MIN_N].iterrows():
            tab[(p, g, float(sv))] = float(x["median"] - gm)
    return tab


def apply_s3(df, tab, hold):
    """r_phys 에서 SV 치우침을 뺀다. 표에 없는 SV: hold=False 면 치우침 0, hold=True 면 'hold' 표시(판정 보류)."""
    df = df.copy()
    key = list(zip(df.pump, df.group, _sv(df).astype(float)))
    off = np.array([tab.get(k, np.nan) for k in key])
    df["hold"] = np.isnan(off) if hold else False
    df["r_phys"] = df.r_phys * np.exp(-np.nan_to_num(off) / 100)
    return df


# --------------------------------------------------------------------------- #
# 변형 S3A — 기준 기간 늘리기 (진단): 통계 · 임계값만 9월 + 10월 정상 날로, 평가는 11월
# --------------------------------------------------------------------------- #
EVAL_FROM = pd.Timestamp("2026-11-01")
OCT_TO = pd.Timestamp("2026-11-01")
HEADPAT = {1: r"1-1|1번\s*헤드", 2: r"1-2|1번\s*헤드", 3: r"2-1|2번\s*헤드", 4: r"2-2|2번\s*헤드", 5: r"3-1|3번\s*헤드", 6: r"3-2|3번\s*헤드", 7: r"4번\s*헤드|4-1|HD4|믹싱헤드\s*4|믹싱헤드\s*\(\s*4"}


def journal_pump_days():
    """일지(2라인)에 그 헤드 작업이 있는 (펌프, 생산일) — 앞뒤 1일 포함."""
    J = pd.read_csv("/Users/jeonjae/Desktop/KTA/DB_Log/기계실_공무반_정리/02_전체업무.csv").fillna("")
    J["d"] = pd.to_datetime(J.작업일, errors="coerce")
    J = J[J.라인번호.astype(str).isin(["2", "미기재"]) & J.d.notna()]
    out = set()
    for hd, pat in HEADPAT.items():
        jj = J[(J.설비상세 + " " + J.이슈).str.contains(pat)]
        for d in jj.d:
            for k in (-1, 0, 1):
                day = (d + pd.Timedelta(days=k)).date()
                out |= {(f"P{hd}", day), (f"I{hd}", day)}
    return out


def extend_baseline(d_ds, d_rp, alerts):
    """10-15 ~ 10-31 재생 자동 운전 사이클 중 정상 날(그 펌프 경보 없음 · 일지 작업 없음)을 학습(fit)으로 붙인다."""
    bad = set(zip(alerts.pump, alerts.t.map(op_day))) | journal_pump_days()
    o = d_rp[(d_rp["mode"] == "자동 운전") & (d_rp.t_start < OCT_TO)].copy()
    o["day"] = o.t_start.map(op_day)
    keep = np.array([(p, d) not in bad for p, d in zip(o.pump, o.day)])
    o = o[keep].assign(role="fit", excluded=False)
    info = o.groupby("pump").day.nunique().to_dict()
    return pd.concat([d_ds, o[[c for c in o.columns if c in d_ds.columns or c == "hold"]]], ignore_index=True), info


# --------------------------------------------------------------------------- #
# 통계 · 임계값 · 채점
# --------------------------------------------------------------------------- #
def make_meta(ds, base_meta, refit):
    meta = json.loads(json.dumps(base_meta))
    if not refit:
        return meta
    ds = add_group(ds)
    if "hold" in ds:
        ds = ds[~ds.hold.astype(bool)]
    meta["stats"] = cae.fit_stats(ds[ds.role == "fit"])
    sc = CycleScorer(_model(), meta)
    s = sc.score(ds[ds.group.isin(meta["stats"])].copy())
    s["in_scope"] = True
    s["score_roll"] = s.sort_values("t_start").groupby("group").score.transform(lambda v: v.rolling(ROLL, min_periods=ROLL).median())
    s["zmax_roll"] = s.sort_values("t_start").groupby("group").zmax.transform(lambda v: v.rolling(ROLL, min_periods=ROLL).median())
    meta["thresholds"] = cal.compute_thresholds(s, list(meta["stats"]))
    return meta


_M = {}
def _model():
    if "m" not in _M:
        _M["m"] = CycleScorer.load().model
    return _M["m"]


def rejudge(rp, meta, tag):
    """재생 사이클을 시간순으로: 채점 → (자동 운전이면) 창 판정 → 진단 → 3일 연속 → show 경보."""
    sc = CycleScorer(_model(), meta)
    s = sc.score(rp.copy())
    s["in_scope"] = s.group.isin(meta["stats"])
    if "hold" in rp:
        s["in_scope"] &= ~rp["hold"].astype(bool).to_numpy()
    win = WindowTracker(meta)
    with redirect_stdout(StringIO()):
        diag = PumpDiagnoser(SET, stats=meta["stats"])
    alerts, lv = [], []
    zcols = [f"zn_{f}" for f in FEATURES]
    Z = s[zcols].to_numpy(float)
    for i, r in enumerate(s.itertuples(index=False)):
        if r.mode != "자동 운전" or not r.in_scope or not np.isfinite(r.score):
            continue
        zn = dict(zip(FEATURES, Z[i]))
        w = win.update(r.pump, r.group, r.score, r.zmax, t=r.t_start, reason=f"{r.top_feature} {r.top_dir}", level=r.level, zn=zn)
        diag.update(r.pump, w, r.t_start)
        lv.append((r.pump, r.t_start, w["pump_level"]))
        for a in diag.alerts(r.t_start):
            if a["show"]:
                alerts.append({"variant": tag, "t": r.t_start, **{k: a.get(k) for k in ("pump", "reason", "level", "message", "pumps")}})
    A_ = pd.DataFrame(alerts); L = pd.DataFrame(lv, columns=["pump", "t", "pump_level"])
    return s, A_, L


# --------------------------------------------------------------------------- #
# 변형 S4 — 주기 재학습 (인과적): 정해진 시각마다 그때까지의 정상 날로 통계 · 임계값을 다시 맞춘다
# --------------------------------------------------------------------------- #
RETRAIN_ANCHOR = pd.Timestamp("2026-10-19 06:00")      # 재생 첫 월요일 06:00 (생산일 시작)
END = pd.Timestamp("2026-11-23 06:00")
ALERT_MIN_PER_DAY = 15.0                                 # 이 펌프 · 날에 '알림' 창이 15분 넘으면 정상 날이 아님 (3일 연속 규칙의 하루 기준과 같게)


def bad_pump_days(A_, L, until, use_level=True):
    """until 전까지: 사람에게 간 경보가 있었던 (펌프, 날) + '알림' 창이 하루 15분 넘은 (펌프, 날) + 일지 작업 (펌프, 날 ±1)."""
    bad = journal_pump_days()
    if len(A_):
        a = A_[A_.t < until]; bad |= set(zip(a.pump, a.t.map(op_day)))
    l = L[L.t < until].sort_values(["pump", "t"]).copy()
    if len(l) and use_level:
        dt = l.groupby("pump").t.diff(-1).abs().dt.total_seconds().clip(upper=120).fillna(0)
        l["m"] = np.where(l.pump_level == "알림", dt / 60, 0.0); l["day"] = l.t.map(op_day)
        mm = l.groupby(["pump", "day"]).m.sum()
        bad |= set(mm[mm >= ALERT_MIN_PER_DAY].index)
    return bad


def rejudge_retrain(d_ds, d_rp, base_meta, tag, weeks, use_level=True):
    """재생을 재학습 시각으로 나눠, 구간마다 그 시점 meta 로 채점 · 판정한다. 창 · 진단 · 3일 연속 상태는 이어진다."""
    sched = [RETRAIN_ANCHOR + pd.Timedelta(weeks=weeks * k) for k in range(20)]
    sched = [t for t in sched if t < END]
    bounds = [d_rp.t_start.min()] + sched + [d_rp.t_start.max() + pd.Timedelta(seconds=1)]
    meta = make_meta(d_ds, base_meta, True)
    win = WindowTracker(meta)
    with redirect_stdout(StringIO()):
        diag = PumpDiagnoser(SET, stats=meta["stats"])
    alerts, lv, scored, log = [], [], [], []
    zcols = [f"zn_{f}" for f in FEATURES]
    for k in range(len(bounds) - 1):
        if k > 0:
            bad = bad_pump_days(pd.DataFrame(alerts), pd.DataFrame(lv, columns=["pump", "t", "pump_level"]), bounds[k], use_level)
            o = d_rp[(d_rp["mode"] == "자동 운전") & (d_rp.t_start < bounds[k])].copy()
            o["day"] = o.t_start.map(op_day)
            o = o[np.array([(p, d) not in bad for p, d in zip(o.pump, o.day)])].assign(role="fit", excluded=False)
            train = pd.concat([d_ds, o[[c for c in o.columns if c in d_ds.columns]]], ignore_index=True)
            meta = make_meta(train, base_meta, True)
            win.thr = meta["thresholds"]
            log.append({"재학습": str(bounds[k]), "추가 정상 날(펌프별)": o.groupby("pump").day.nunique().to_dict()})
            print(f"  {tag} 재학습 {bounds[k]:%m-%d}: 추가 정상 날 {o.groupby('pump').day.nunique().to_dict()}", flush=True)
        seg = d_rp[(d_rp.t_start >= bounds[k]) & (d_rp.t_start < bounds[k + 1])]
        if not len(seg):
            continue
        s = CycleScorer(_model(), meta).score(seg.copy())
        s["in_scope"] = s.group.isin(meta["stats"])
        Z = s[zcols].to_numpy(float)
        for i, r in enumerate(s.itertuples(index=False)):
            if r.mode != "자동 운전" or not r.in_scope or not np.isfinite(r.score):
                continue
            zn = dict(zip(FEATURES, Z[i]))
            w = win.update(r.pump, r.group, r.score, r.zmax, t=r.t_start, reason=f"{r.top_feature} {r.top_dir}", level=r.level, zn=zn)
            diag.update(r.pump, w, r.t_start)
            lv.append((r.pump, r.t_start, w["pump_level"]))
            for a in diag.alerts(r.t_start):
                if a["show"]:
                    alerts.append({"variant": tag, "t": r.t_start, **{kk: a.get(kk) for kk in ("pump", "reason", "level", "message", "pumps")}})
        scored.append(s)
    json.dump(log, open(f"{OUT}/{tag}_retrain_log.json", "w"), ensure_ascii=False, indent=1, default=str)
    return pd.concat(scored), pd.DataFrame(alerts), pd.DataFrame(lv, columns=["pump", "t", "pump_level"])


def summarize(tag, A_, L):
    A_ = A_.copy(); A_["day"] = A_.t.map(op_day)
    pd_ = A_.groupby(["pump", "reason", "day"]).size().reset_index()
    alert_frac = L.assign(a=L.pump_level == "알림").groupby("pump").a.mean() * 100
    return {"경보(show)": len(A_), "펌프·사유·날": len(pd_), "펌프·날": A_.groupby(["pump", "day"]).ngroups,
            "사유별": A_.reason.value_counts().to_dict(), "펌프별": A_.pump.value_counts().to_dict(),
            "알림 창 비율 %": alert_frac.round(2).to_dict()}


def main(variants):
    t0 = time.time()
    ds, rp = load_data()
    base_meta = json.load(open(f"{ROOT}/backend/models/pump_cycle/meta.json"))
    print(f"데이터: 학습셋 {len(ds):,} · 재생 {len(rp):,} 사이클 ({time.time() - t0:.0f}s)", flush=True)
    res = {}
    for vv in variants:
        v, use_k = vv.split("+")[0], vv.endswith(("+K", "+Kp"))      # "S3A+K" → S3A 위에 P0 → K0 (P-09), "+Kp" → POL 만
        ksuf = vv[len(v):]                                             # 출력 파일 이름 꼬리 ("", "+K", "+Kp")
        if v == "S0":
            d_ds, d_rp, refit = ds, rp, False
        elif v in ("S1", "S2", "S3", "S3h", "S3A") or v.startswith("S4w"):
            if "H" not in ds:
                ds["H"] = heat_state(ds); rp["H"] = heat_state(rp)
            b_ds, b_rp = ds, rp
            if use_k:
                if "FT0r" not in ds:
                    F = ft0_series(); ds["FT0r"] = attach_ft0(ds, F); rp["FT0r"] = attach_ft0(rp, F)
                    print(f"K0: FT0 붙음 학습셋 {ds.FT0r.notna().mean() * 100:.1f}% · 재생 {rp.FT0r.notna().mean() * 100:.1f}%", flush=True)
                kref = fit_k0(ds)
                b_ds, b_rp = apply_k0(ds, kref, ksuf == "+Kp"), apply_k0(rp, kref, ksuf == "+Kp")
                print("K0 기준 순환 유량:", {p: round(x) for p, x in kref.items()}, flush=True)
            co = fit_s1(b_ds)
            json.dump(co, open(f"{OUT}/S1{ksuf}_coefs.json", "w"), ensure_ascii=False, indent=1)
            print("S1 계수:", {p: {k: (round(x, 2) if isinstance(x, float) else x) for k, x in c.items() if k in ("beta_r", "beta_p0", "beta_t", "K")} for p, c in co.items()}, flush=True)
            d_ds, d_rp, refit = apply_s1(b_ds, co), apply_s1(b_rp, co), True
            if v != "S1":
                c2 = fit_s2(d_ds)
                json.dump({p: {k: x for k, x in c.items() if k != "ref_r"} for p, c in c2.items()}, open(f"{OUT}/S2{ksuf}_coefs.json", "w"), ensure_ascii=False, indent=1)
                fin = {}
                d_ds, st_ds = apply_s2(d_ds.sort_values("t_start"), c2, auto_only=False, final=fin)
                d_rp, st_rp = apply_s2(d_rp, c2, init=fin)
                print("S2 학습셋 끝 기준(P0 %, r %):", {p: tuple(round(x, 1) for x in v) for p, v in fin.items() if any(v)}, flush=True)
                st_ds.assign(src="dataset").pipe(lambda x: pd.concat([x, st_rp.assign(src="replay")])).to_csv(f"{OUT}/S2{ksuf}_steps.csv", index=False, encoding="utf-8-sig")
                print(f"S2 계단: 학습셋 {len(st_ds)} (새 정상 {int(st_ds.adopt.sum())}) · 재생 {len(st_rp)} (새 정상 {int(st_rp.adopt.sum())})", flush=True)
            if v in ("S3", "S3h", "S3A") or v.startswith("S4w"):
                tab = fit_s3(d_ds)
                pd.DataFrame([(*k, x) for k, x in tab.items()], columns=["pump", "group", "SV", "off_pct"]).to_csv(f"{OUT}/S3{ksuf}_table.csv", index=False, encoding="utf-8-sig")
                d_ds, d_rp = apply_s3(d_ds, tab, v == "S3h"), apply_s3(d_rp, tab, v == "S3h")
                print(f"S3 표: {len(tab)}칸 · 재생 판정 보류 {d_rp.hold.mean() * 100:.1f}%", flush=True)
            if v == "S3A":
                d_ds, info = extend_baseline(d_ds, d_rp, pd.read_pickle(f"{OUT}/S3{ksuf}_alerts.pkl"))
                print("S3A 10월 정상 날 수(펌프별):", info, flush=True)
        if v.startswith("S4w"):
            s, A_, L = rejudge_retrain(d_ds, d_rp, base_meta, vv, int(v[3:].rstrip("s")), use_level=not v.endswith("s"))
        else:
            meta = make_meta(d_ds, base_meta, refit)
            s, A_, L = rejudge(d_rp, meta, vv)
        A_.to_pickle(f"{OUT}/{vv}_alerts.pkl"); L.to_pickle(f"{OUT}/{vv}_levels.pkl")
        s[["pump", "t_start", "mode", "group", "score", "zmax", "level"] + [f"zn_{f}" for f in FEATURES]].to_pickle(f"{OUT}/{vv}_scored.pkl")
        res[vv] = summarize(vv, A_, L)
        print(f"== {vv} ({time.time() - t0:.0f}s):", json.dumps(res[vv], ensure_ascii=False), flush=True)
    json.dump(res, open(f"{OUT}/summary_{'_'.join(variants)}.json", "w"), ensure_ascii=False, indent=1, default=str)

if __name__ == "__main__":
    main(sys.argv[1:] or ["S0", "S1"])
