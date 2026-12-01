"""운영 기준선용 원시 펌프 데이터 받기 — 재생 캐시(cache/raw/pump/<날>.pkl.xz)와 같은 태그 · 같은 형식.

    venv/bin/python model_review_1103/pump_check/stepwise/fetch_days.py 2026-09-10 2026-10-14 2026-11-23 2026-11-30
    (시작 끝 쌍을 여러 개 줄 수 있다. 끝 날짜 포함)

- 태그 = 이미 받은 10-15 파일의 열(source 제외) 그대로 — review_lib.db.fetch_day 와 같은 경로로 저장
- 현장 DB 보호: 하루씩, 날 사이 SLEEP 초, 실패 시 30 / 60 / 120초 뒤 재시도. 이미 있는 날은 건너뜀
"""
import sys, time
import pandas as pd

ROOT = "/Users/jeonjae/Desktop/KTA/DB_Log/model_review_1103"
sys.path.insert(0, ROOT)
from review_lib import db, paths  # noqa: E402

SLEEP = 5.0
WAITS = (0, 30, 60, 120)


def main(pairs):
    tags = [c for c in pd.read_pickle(f"{ROOT}/cache/raw/pump/2026-10-15.pkl.xz").columns if c != "source"]
    days = []
    for a, b in zip(pairs[::2], pairs[1::2]):
        days += list(pd.date_range(a, b, freq="D"))
    todo = [d for d in days if not (paths.CACHE_DIR / "raw" / "pump" / f"{d:%Y-%m-%d}.pkl.xz").exists()]
    print(f"태그 {len(tags)}개 · 날 {len(days)}개 중 받을 것 {len(todo)}개", flush=True)
    t_all = time.time()
    for i, d in enumerate(todo, 1):
        t0, status, n = time.time(), "FAIL", 0
        for w in WAITS:
            if w:
                print(f"   재시도 {w}초 대기", flush=True); time.sleep(w)
            try:
                df = db.fetch_day(d, tags, "pump")
                if df is not None and not df.empty:
                    status, n = "ok", len(df)
                    miss = [t for t in tags if t not in df.columns]
                    break
                status = "빈 결과"
            except Exception as e:                              # noqa: BLE001
                status = f"FAIL {type(e).__name__}: {e}"[:160]
        el = time.time() - t_all
        print(f"[{i}/{len(todo)}] {d:%m-%d} {status} {n:,}행 {time.time() - t0:.0f}s "
              f"(경과 {el / 60:.1f}분 · 남은 {el / i * (len(todo) - i) / 60:.1f}분)"
              + (f" 없는 태그 {len(miss)}개 {miss[:5]}" if status == "ok" and miss else ""), flush=True)
        time.sleep(SLEEP)


if __name__ == "__main__":
    main(sys.argv[1:])
