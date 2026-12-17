"""기준선용 사이클 표 — 원시 틱을 운영 실시간 코드(backend v2.1 PumpRealtimeGroup)에 엣지처럼(0.5초 스로틀) 넣는다.

    venv/bin/python model_review_1103/pump_check/stepwise/replay_cycles.py 2026-09-10 2026-11-30   (끝 포함, 병렬)

- 입력: 통합 캐시 model_review_1103/cache/raw/pump/<날>.pkl.xz 가 있으면 그것(14대 한 번에),
        없으면 9월 펌프별 캐시 DB_Log/cache/pump_raw/<펌프>/<날>[_partial].pkl.xz (펌프마다 따로 — 실시간 코드는
        펌프마다 자기 태그가 있는 줄에서만 진행하므로 같다)
- 자산은 운영 그대로(backend/models/pump_cycle, adjust.json 없음) → 사이클 피처는 보정 전 원래 값, mode 는 운영 판정 그대로
- 날마다 새로 시작한다(00 ~ 06시는 정지). 출력 out/cycles/<날>.pkl (사이클 표). 이미 있으면 건너뜀
"""
import os, pickle, sys, time
from contextlib import redirect_stdout
from io import StringIO
from multiprocessing import Pool
import pandas as pd

ROOT = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103"
COMB = f"{ROOT}/cache/raw/pump"
PER = "/Users/jeonjae/Desktop/KTA/DB_Log/cache/pump_raw"
OUT = f"{ROOT}/pump_check/stepwise/out/cycles"
PUMPS = [f"{a}{i}" for i in range(1, 8) for a in "PI"]
THROTTLE = 0.5
sys.path.insert(0, ROOT)


def _group(pumps=None):
    from review_lib import backend
    backend.use("v2.1")
    with redirect_stdout(StringIO()):
        from tools_yeji.pump_models.pump_realtime import PumpRealtimeGroup

    class Rec(PumpRealtimeGroup):
        def _on_cycle(self, p, cy, t):
            super()._on_cycle(p, cy, t)
            rec = self.cycles[-1]
            for k, v in cy.items():
                rec.setdefault(k, v)

    g = Rec(pumps=pumps, keep_cycles=None)
    assert g.adj is None, "운영 자산에 adjust.json 이 있다 — 보정 전 피처가 아니다"
    return g


def _feed(g, d):
    d = d.drop(columns=["source"], errors="ignore")
    cols, ts = list(d.columns), d.index
    utc = ts.tz_localize("Asia/Seoul").tz_convert("UTC").tz_localize(None)
    epoch = ((utc - pd.Timestamp("1970-01-01")) / pd.Timedelta(seconds=1)).to_numpy(float)
    vals = d.to_numpy(dtype=object); kept = None
    for i in range(len(d)):
        if kept is not None and epoch[i] - kept < THROTTLE:
            continue
        kept = epoch[i]
        g.update(epoch[i], dict(zip(cols, vals[i])))


def run_day(day):
    f = f"{OUT}/{day}.pkl"
    if os.path.exists(f):
        return day, "있음"
    t0 = time.time()
    if os.path.exists(f"{COMB}/{day}.pkl.xz"):
        g = _group(); _feed(g, pd.read_pickle(f"{COMB}/{day}.pkl.xz"))
        cyc, src = pd.DataFrame(list(g.cycles)), "통합"
    else:
        parts = []
        for p in PUMPS:
            path = next((x for x in (f"{PER}/{p}/{day}.pkl.xz", f"{PER}/{p}/{day}_partial.pkl.xz") if os.path.exists(x)), None)
            if path is None:
                continue
            g = _group([p]); _feed(g, pd.read_pickle(path))
            parts.append(pd.DataFrame(list(g.cycles)))
        if not parts:
            return day, "원시 없음"
        cyc, src = pd.concat(parts, ignore_index=True), "펌프별"
    pickle.dump(cyc, open(f + ".tmp", "wb")); os.replace(f + ".tmp", f)
    return day, f"{src} {len(cyc):,} 사이클 {time.time() - t0:.0f}s"


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    days = [f"{d:%Y-%m-%d}" for d in pd.date_range(sys.argv[1], sys.argv[2], freq="D")]
    with Pool(min(int(os.environ.get("NPROC", 8)), len(days))) as pool:
        for day, msg in pool.imap_unordered(run_day, days):
            print(day, msg, flush=True)
