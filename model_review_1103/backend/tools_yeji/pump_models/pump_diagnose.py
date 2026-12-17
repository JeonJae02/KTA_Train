# tools_yeji/pump_models/pump_diagnose.py
"""펌프 진단 — 창 판정 결과를 "어디가 왜" 로 해석해 경보 목록으로 낸다.

    classify_all (+ 헤드)   이 사이클 창에서 증거 E 이상인 사유 전부. 우선순위로 고르지 않는다
      └ PersistFilter       (펌프, 사유) 마다: 그날 누적 15분 이상 뜬 날이 생산일 3일 연속이면 확정 (pump_persist.py)
         └ alerts()         확정 사유 중 우선순위로 하나 → 아래 경보 형식 그대로
AE 점수로만 알림이고 규칙 증거가 모두 E 미만이면(예전 pattern) 사유가 없으므로 경보도 없다 — 봐도 할 일이 없어서 뺐다 (2026-11-30).

지속 필터는 사유 이름만 보고 시간을 센다 — RULES·evidence 를 고쳐도 필터는 손댈 필요가 없다.
show=True 는 운영일마다 (펌프, 사유) 가 처음 나갈 때. 덧붙는 필드 codes (확정 사유 전부, 우선순위 순), streak (연속 생산일).

규칙표·문구표는 RULES. 경보 {reason, priority, type, message, show, pumps, part}
(+ 참고 필드 pump, head, level, evidence, label, relay, relay_fallback). 근무 단위 유지는 Pump_Monitor 가 한다.
relay(헤드 SOL·PT 릴레이 주소)는 채워만 둔다 — 나중에 헤드 판정을 헤드 SOL 마커에도 띄울 때 쓸 자리.
"""
# 자동 생성 — DB_Log/HDI_MODEL/relay_port/make_port.py. 원본: HDI_MODEL/cycle_ae/diagnose.py
from collections import deque

import numpy as np
import pandas as pd

from config.topology_config import RELAY_CONFIG
from tools_yeji.pump_models.pump_params import load_settings
from tools_yeji.pump_models.pump_persist import PersistFilter, op_day

E = 0.5                     # 판정 최소 증거 (정상 한계의 절반, 창 10사이클 중앙값 기준)
STRONG = 5.0                # 유량계 "고장": 펌프 잔차 ≤ −STRONG 이고 압력은 안 내려감 (RP ≥ −E/2)
COMMON_WINDOW_MIN = 30      # 여러 펌프 동시 판정 창
COMMON_MIN_PUMPS = 3
#: 지속 필터 (pump_persist.py) — 그날 그 사유로 알림 누적 15분 이상인 날이 생산일 3일 연속이면 확정 (2026-11-23 한 달 재생)
PERSIST = {"min_minutes": 15, "days": 3, "min_cycles": 100, "max_gap_sec": 300,
           "bypass": ("flowmeter_fail", "pump_output_trend")}
#: 서서히 저하 추세 (pump_output_trend, 2026-12-01 P-17) — 3일 규칙을 기다리지 않는다.
#: 근거: P5 11/21 매터링 펌프 교체 전 2.5일 동안 잔차가 계속 내려감(첫 징후 → 교체가 3일보다 짧다). 재생에서 교체 2.7일 전 · P7 유량계 전조 7시간 전
TREND_H = 24.0              # 비교 구간 (생산시간 — 사이클 사이 간격을 max_gap_sec 까지만 센다)
TREND_D = 0.4               # 그 사이 잔차 창 zn 하락
TREND_MIN_PCT = 0.5         # 원래 값(펌프 잔차 %)으로도 이만큼 — 정상 폭이 아주 좁은 펌프의 z 부풀림 방지 (I4 −0.15%)
TREND_LONG_STOP_H = 36.0    # 비교 구간에 이보다 긴 정지가 끼면 보지 않는다 — 연휴 뒤 일시 변화 (P1 9/28). 일요일(약 30시간)은 괜찮다


# --------------------------------------------------------------------------- #
# 규칙표 · 문구표
# --------------------------------------------------------------------------- #
RULES = {
    "flowmeter_fail": {"part": "flowmeter", "type": "flow", "priority": 0,
                       "message": "유량계 고장 의심 · 유량값 급감, 토출 압력은 정상",
                       "when": "PR ≤ −5 이고 RP ≥ −0.25 (압력은 안 내려감)"},
    "head_resistance_high": {"part": "head", "type": "pressure", "priority": 1,
                             "message": "헤드 토출 저항 증가 · POL·ISO 동시 압력 상승 (노즐·믹싱헤드 점검)",
                             "when": "같은 헤드 슬롯 POL·ISO 둘 다 RP 또는 P0 ≥ 0.5"},
    "head_resistance_low": {"part": "head", "type": "pressure", "priority": 1,
                            "message": "헤드 토출 저항 감소 · POL·ISO 동시 압력 하강 (노즐 마모·인젝션 열림 점검)",
                            "when": "같은 헤드 슬롯 POL·ISO 둘 다 RP 또는 P0 ≤ −0.5"},
    "pump_output_trend": {"part": "pump", "type": "pump", "priority": 1,
                          "message": "펌프 성능 저하 진행 중 · 같은 RPM 대비 유량이 하루 사이 계속 줄어듦 (펌프 마모·흡입 점검)",
                          "when": "pump_output_low 이면서 잔차 창이 24 생산시간 동안 서서히 0.4 zn · 0.5%p 이상 하락 (3일 규칙 bypass)"},
    "pump_output_low": {"part": "pump", "type": "pump", "priority": 2,
                        "message": "펌프 성능 저하 · 같은 RPM 대비 유량·압력 함께 감소 (펌프 마모·필터 점검)",
                        "when": "증거 −PR (PR ≤ −0.5 이고 RP ≤ +0.25 — 압력이 오르지 않음)"},
    "line_resistance_high": {"part": "pressure", "type": "pressure", "priority": 3,
                             "message": "토출 배관 저항 증가 · 같은 유량 대비 압력 상승(필터 점검)",
                             "when": "증거 max(RP, P0)"},
    "line_resistance_low": {"part": "pressure", "type": "pressure", "priority": 3,
                            "message": "토출 배관 저항 감소 · 같은 유량 대비 압력 하강 (노즐 열림·누설 의심)",
                            "when": "증거 max(−RP, −P0)"},
    "flow_reading_high": {"part": "flowmeter", "type": "flow", "priority": 4,
                          "message": "유량값 증가 · 같은 RPM 대비 유량 상승 (유량계·슬립 확인)",
                          "when": "증거 PR (|RP| < 0.5 일 때)"},
    "response_change": {"part": "pump", "type": "pump", "priority": 4,
                        "message": "펌프 응답 변화 · 증압·감속·압력해제 시간이 평소와 다름 (모터 점검)",
                        "when": "증거 max |응답 시간, 감속 반감, 압력 해제 반감|"},
    "flow_fluctuation": {"part": "flowmeter", "type": "flow", "priority": 5,
                         "message": "유량 흔들림 변화 · 유량 신호가 평소와 다르게 흔들림 (유량계·기포 확인)",
                         "when": "증거 |CV|"},
}
COMMON_SUFFIX = " — 같은 시각 다른 펌프 {n}대도 같은 판정 (재료 온도·공정 조건 등 공통 원인 확인)"


def evidence(z):
    """z: {피처: 창 중앙 zn}. 반환 {규칙: 증거} (헤드·고장 규칙 제외 — 그건 상위에서).
    유량계 측정 이상(flowmeter_low: 펌프 잔차만 낮고 압력은 정상)은 뺐다 (2026-11-30). 유량 되먹임이 없어 유량값이 조금
    낮게 읽혀도 실제 토출은 그대로라 할 일이 없고, 재생에서는 P2 펌프 교체 뒤 새 수준(−1.6%)에 '유량계' 이름을 붙여
    배관 저항 증가를 가렸다. 크게 망가지면 flowmeter_fail, 실제 배합 어긋남은 FT/SV 규칙(P-08)이 본다."""
    g = lambda k: float(z.get(k, 0.0)) if z.get(k) is not None and np.isfinite(z.get(k)) else 0.0  # noqa: E731
    PR, RP, P0, CV = g("pump_resid"), g("r_phys"), g("P0"), g("ft_cv")
    SH = max(abs(g("t_self")), abs(g("decel_half_sec")), abs(g("release_half_sec")))
    return {
        # 정량 펌프가 덜 보내면 고정 저항에서 압력도 같은 비율로 내려간다. 압력의 정상 폭이 잔차보다 넓어 z로는 작게 나오므로
        # (P5 11/18 ~ 20: 잔차 −0.6 ~ −0.8, 압력 −0.3) '압력이 오르지 않음'만 본다 — 압력이 오르면 배관 저항 쪽 (2026-12-01 P-17)
        "pump_output_low": max(0.0, -PR) if (PR <= -E and RP <= E / 2) else 0.0,
        "line_resistance_high": max(RP, P0, 0.0) if RP >= 0 or P0 >= E else 0.0,
        "line_resistance_low": max(-RP, -P0, 0.0) if RP <= 0 or P0 <= -E else 0.0,
        "flow_reading_high": max(0.0, PR) if abs(RP) < E else 0.0,
        "response_change": SH,
        "flow_fluctuation": abs(CV),
    }


def _flowmeter_fail(z):
    """펌프 잔차 ≤ −STRONG 이고 압력은 안 내려감 → 유량계 고장 (3일 기다리지 않음, PERSIST bypass)."""
    g = lambda k: float(z.get(k, 0.0)) if z.get(k) is not None and np.isfinite(z.get(k)) else 0.0  # noqa: E731
    return -g("pump_resid") >= STRONG and g("r_phys") >= -E / 2


def classify(z):
    """창 중앙 zn → (규칙 코드, 증거). 펌프 하나만 보고 증거가 가장 큰 것 하나 — 확인용 (경보는 classify_all). 없으면 None."""
    if not z:
        return None, {}
    ev = evidence(z)
    if _flowmeter_fail(z):
        return "flowmeter_fail", ev
    code = max(ev, key=ev.get)
    return (code if ev[code] >= E else None), ev


def classify_all(z):
    """창 중앙 zn → (증거 E 이상인 사유 전부, 증거). 하나로 고르지 않는다 — 우선순위 높은 사유가 낮은 사유의
    연속성을 가리지 않게, 지속 필터에는 전부 넘기고 고르는 건 띄울 때 한다. 아무것도 없으면 빈 집합."""
    if not z:
        return set(), {}
    ev = evidence(z)
    codes = {k for k, v in ev.items() if v >= E}
    if _flowmeter_fail(z):
        codes.add("flowmeter_fail")
    return codes, ev


# --------------------------------------------------------------------------- #
# 릴레이 주소 — topology
# --------------------------------------------------------------------------- #
HEAD_SOL = {("HD1", 1): "Head_1 Injection SOL", ("HD1", 2): "Head_1-2 Injection SOL",
            ("HD2", 1): "Head_2 Injection 1 SOL", ("HD2", 2): "Head_2 Injection_2 SOL",
            ("HD3", 1): "Head_3 Injection SOL", ("HD3", 2): "Head_3-2 Injection SOL",
            ("HD4", 1): "Head_4 Injection SOL"}


class RelayResolver:
    def __init__(self, relays=None):
        self.relays = RELAY_CONFIG if relays is None else relays
        self.by_part = {v["partName"]: k for k, v in self.relays.items()}

    def __call__(self, part, pump, head_slot):
        """반환 (relay 주소, fallback 여부)."""
        pt = f"Scale_Out___PT_{pump}"
        if part == "pressure":
            return pt, False
        if part == "flowmeter":
            ft = f"Scale_Out___FT_{pump}"
            return (ft, False) if ft in self.relays else (pt, True)
        if part == "head":
            rid = self.by_part.get(HEAD_SOL.get(head_slot, ""))
            return (rid, False) if rid else (pt, True)
        return pt, True                                     # 펌프 본체·모터 — 릴레이 없음


# --------------------------------------------------------------------------- #
# 진단기
# --------------------------------------------------------------------------- #
class PumpDiagnoser:
    """사이클마다 ① 사유 전부 뽑기(classify_all + 헤드) → ② 지속 필터(PersistFilter) → alerts() 에서 ③ 우선순위로 하나 골라
    릴레이 경보 형식으로 낸다. ①·③ 은 규칙이 바뀌면 같이 바뀌고, ② 는 사유 이름만 보므로 그대로 둔다."""

    def __init__(self, settings=None, persist=None, persist_path=None, stats=None):
        """stats: meta["stats"] — 잔차 zn 을 원래 값(%)으로 바꾸는 데 쓴다(추세 크기 조건). 없으면 크기 조건을 건너뛴다."""
        s = settings or load_settings()
        self.slot = {p: (v["head"], v["slot"]) for p, v in s["pumps"].items()}
        self.name = {p: v["name"] for p, v in s["pumps"].items()}
        self.resolve = RelayResolver()
        self.persist = persist or PersistFilter(**PERSIST, state_path=persist_path)
        self.state = {}                                     # pump -> {z, code, codes, confirmed, ev, t, od} (알림 등급일 때만)
        self.recent = deque(maxlen=500)                     # (t, pump, code) — 동시 판정 (띄운 경보 기준)
        self._shown = set()                                 # (운영일, 펌프들, 사유) — 그날 이미 show=True 로 낸 것
        # 추세: 펌프마다 (생산시간, 잔차 창 zn) — 자동운전 사이클마다. 재시작하면 비어서 24 생산시간 뒤부터 본다
        self._hist = {}
        self._last_t = {}
        self._long_stop = {}                                # pump -> 마지막 긴 정지 직후의 생산시간
        pct = {}
        for k, st in (stats or {}).items():
            pct.setdefault(k.split("|")[0], []).append(st["zq"]["pump_resid"] * st["scale"]["pump_resid"])
        self._pct = {p: float(np.median(v)) for p, v in pct.items()}   # zn 1 = 잔차 몇 %

    def update(self, pump, w, t):
        """w: WindowTracker.update 결과. 자동운전 사이클마다 부른다 — 정상 사이클도 지속 필터의 시간·생산일 계산에 쓴다."""
        t = pd.Timestamp(t)
        self._record(pump, w.get("zn_med"), t)
        alert = w.get("pump_level") == "알림"
        codes, ev = classify_all(w.get("zn_med")) if alert else (set(), {})
        if alert and "pump_output_low" in codes and self._trend(pump):
            codes.add("pump_output_trend")
        if alert:
            # 헤드: 짝도 알림 상태이고 같은 방향 저항이 떠 있으면 헤드 사유를 더한다 (배관 사유도 그대로 둔다 — 띄울 때 헤드가 이긴다)
            partner = self._partner(pump)
            ps = self.state.get(partner) if partner else None
            for d in ("high", "low"):
                if ps and f"line_resistance_{d}" in codes and f"line_resistance_{d}" in ps["codes"]:
                    codes.add(f"head_resistance_{d}")
        confirmed = self.persist.update(pump, codes, t)
        if not alert:
            self.state.pop(pump, None)
            return
        self.state[pump] = {"z": w.get("zn_med") or {}, "code": classify(w.get("zn_med"))[0], "codes": codes,
                            "confirmed": confirmed, "ev": ev, "t": t, "od": op_day(t)}

    def _record(self, pump, z, t):
        q = self._hist.setdefault(pump, deque(maxlen=20000))
        last = self._last_t.get(pump)
        gap = (t - last).total_seconds() if last is not None else None
        pt = q[-1][0] + min(gap, PERSIST["max_gap_sec"]) / 3600.0 if (q and gap is not None) else 0.0
        if gap is not None and gap > TREND_LONG_STOP_H * 3600:
            self._long_stop[pump] = pt
        self._last_t[pump] = t
        pr = (z or {}).get("pump_resid")
        if pr is not None and np.isfinite(pr):
            q.append((pt, float(pr)))

    def _trend(self, pump):
        """잔차 창이 최근 TREND_H 생산시간 동안 서서히(한 시간 하락 ≤ 전체의 절반) TREND_D zn · TREND_MIN_PCT % 이상 내려갔고
        지금 ≤ −E 이며, 그 구간에 긴 정지가 없는가."""
        q = self._hist.get(pump)
        if not q or q[-1][0] < TREND_H:
            return False
        a = np.array(q)
        now_t = a[-1, 0]
        a = a[a[:, 0] >= now_t - TREND_H - 0.5]
        b = np.floor(a[:, 0] - (now_t - TREND_H)).astype(int)     # 생산시간 1시간 칸 (−1 ~ 24)
        keys = np.unique(b)
        if len(keys) < 12 or keys.min() > 1:
            return False
        med = np.array([np.median(a[b == k, 1]) for k in keys])
        past, now = float(np.median(med[:2])), float(med[-1])
        drop = past - now
        if now > -E or drop < TREND_D:
            return False
        if self._pct and drop * self._pct.get(pump, 1.0) < TREND_MIN_PCT:
            return False
        ls = self._long_stop.get(pump)
        if ls is not None and ls >= now_t - TREND_H - 0.5:
            return False
        return float(np.max(-np.diff(med))) <= 0.5 * drop

    def _partner(self, pump):
        other = ("I" if pump.startswith("P") else "P") + pump[1:]
        return other if other in self.slot and self.slot[other] == self.slot.get(pump) else None

    def _pick(self, pump, st):
        """확정 사유 중 띄울 것 하나: 우선순위 → 같으면 오늘 오래 뜬 쪽. 없으면 None."""
        cand = list(st["confirmed"])
        if not cand:
            return None
        mins = self.persist.minutes(pump, st["od"])
        return min(cand, key=lambda c: (RULES[c]["priority"], -mins.get(c, 0)))

    def alerts(self, t):
        """이번 tick 의 경보 목록 (릴레이 형식). 알림 등급이면서 확정 사유가 있는 펌프만.
        show=True 는 운영일마다 (펌프, 사유) 가 처음 나갈 때 — Pump_Monitor 가 그때 띄우기 시작하고, 이후 show=False 로 유지 연장."""
        t = pd.Timestamp(t)
        od = op_day(t)
        # 확정은 그 운영일 것 — 마지막 사이클이 전 운영일인 펌프(멈춘 채 날이 바뀜)는 내지 않는다
        top = {p: (self._pick(p, st) if st["od"] == od else None) for p, st in self.state.items()}
        out, done = [], set()
        for pump, st in sorted(self.state.items()):
            code = top[pump]
            if pump in done or code is None:
                continue
            others = sorted((c for c in st["confirmed"] if c != code), key=lambda c: RULES[c]["priority"])
            info = {"codes": [code] + others, "streak": self.persist.streak(pump, code, st["od"])}
            if code.startswith("head_"):
                partner = self._partner(pump)
                ps = self.state.get(partner) if partner else None
                head = self.slot[pump]
                relay, fb = self.resolve("head", pump, head)
                pol, iso = (pump, partner) if pump.startswith("P") else (partner, pump)
                line = code.replace("head_", "line_")
                out.append(self._alert(code, relay, fb, pol, head, show=self._first(st["od"], (pol, iso), code, pump, t),
                                       ev={pump: st["ev"].get(line), partner: ps["ev"].get(line) if ps else None},
                                       label=f"{head[0]}-{head[1]} {pol}·{iso}", pumps=[pol, iso], info=info))
                done.add(pump)
                if top.get(partner) == code:
                    done.add(partner)
                continue
            relay, fb = self.resolve(RULES[code]["part"], pump, self.slot[pump])
            n_same = len({p for (tt, p, c) in self.recent
                          if c == code and p != pump and abs((tt - st["t"]).total_seconds()) <= COMMON_WINDOW_MIN * 60})
            out.append(self._alert(code, relay, fb, pump, self.slot[pump], show=self._first(st["od"], (pump,), code, pump, t),
                                   ev=st["ev"].get(code), common=n_same + 1 if n_same + 1 >= COMMON_MIN_PUMPS else 0,
                                   info=info))
            done.add(pump)
        return out

    def _first(self, od, pumps, code, pump, t):
        """그 운영일에 (펌프들, 사유) 가 처음이면 True 로 기록하고 동시 판정 목록에 넣는다."""
        key = (od, pumps, code)
        if key in self._shown:
            return False
        self._shown = {k for k in self._shown if k[0] >= od} | {key}
        self.recent.append((t, pump, code))
        return True

    def _alert(self, code, relay, fallback, pump, head, show, ev, label=None, common=0, pumps=None, info=None):
        r = RULES[code]
        msg = r["message"] + (COMMON_SUFFIX.format(n=common - 1) if common else "")
        return {"relay": relay, "reason": f"pump_{code}", "priority": r["priority"], "type": r["type"],
                "message": msg, "show": bool(show),
                "pump": pump, "pumps": pumps or [pump], "head": f"{head[0]}/{head[1]}", "part": r["part"], "level": "알림",
                "evidence": ev, "relay_fallback": fallback, "label": label or self.name.get(pump, pump), **(info or {})}
