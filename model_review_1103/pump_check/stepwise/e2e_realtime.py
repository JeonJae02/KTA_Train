"""실시간 코드(backend PumpRealtimeGroup + pump_adjust) 끝까지 확인 — 원시 틱을 엣지처럼(0.5초 스로틀) 넣는다.

    venv/bin/python model_review_1103/pump_check/stepwise/e2e_realtime.py ASSET_DIR DAY [DAY ...]
상태(보정 · 3일 규칙)는 out/e2e_state/ 에 쌓인다 — 날을 이어서 넣으면 운영처럼 이어진다. 결과 out/e2e_<첫날>_<끝날>.pkl
"""
import os, pickle, sys, time
import numpy as np, pandas as pd
ROOT = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103"
sys.path.insert(0, ROOT)
from contextlib import redirect_stdout
from io import StringIO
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


def main(asset, days):
    st = os.path.join(ROOT, "pump_check/stepwise/out/e2e_state"); os.makedirs(st, exist_ok=True)
    g = Rec(artifact_dir=asset, data_dir=st, keep_cycles=None)
    alerts = []
    for day in days:
        t0 = time.time()
        d = pd.read_pickle(f"{ROOT}/cache/raw/pump/{day}.pkl.xz").drop(columns=["source"])
        cols = list(d.columns); ts = d.index
        utc = ts.tz_localize("Asia/Seoul").tz_convert("UTC").tz_localize(None)
        epoch = ((utc - pd.Timestamp("1970-01-01")) / pd.Timedelta(seconds=1)).to_numpy(float)
        vals = d.to_numpy(dtype=object); kept = None
        for i in range(len(d)):
            if kept is not None and epoch[i] - kept < 0.5:
                continue
            kept = epoch[i]
            for a in g.update(epoch[i], dict(zip(cols, vals[i]))):
                if a["show"]:
                    alerts.append({"time": ts[i], **a})
        print(day, len(g.cycles), "cycles", f"{time.time() - t0:.0f}s", flush=True)
    g.adj.save()
    out = {"cycles": pd.DataFrame(list(g.cycles)), "alerts": pd.DataFrame(alerts), "steps": list(g.adj.log)}
    pickle.dump(out, open(f"{ROOT}/pump_check/stepwise/out/e2e_{days[0]}_{days[-1]}.pkl", "wb"))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2:])
