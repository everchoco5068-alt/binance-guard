"""
Binance Futures Guard
- 레버리지 1x 강제 (WebSocket 즉시 + 10초 폴링)
- 자동 손절 (설정 % 손실 시)
- 일일 수익 목표 달성 시 거래 잠금
- 일일 손실 한도 초과 시 거래 잠금
- 분할매수: 1차 진입 잔액 10%(설정 가능) 초과 금지
- 목표: $65 -> $65,000  (2026-04-04 ~ 2026-12-31, 271일)
"""
import os
import sys
import json
import math
import time
import threading
from datetime import date, datetime

import websocket
from flask import Flask, jsonify, request, render_template
from binance_client import BinanceClient

sys.stdout.reconfigure(encoding="utf-8")

# ── 상수 ──────────────────────────────────────────────────────────
GOAL_START        = 65.0
GOAL_END          = 65_000.0
GOAL_DAYS         = 271
GOAL_START_DATE   = "2026-04-04"
CHECK_INTERVAL    = 10
WS_KEEPALIVE_SEC  = 25 * 60

CONFIG_FILE = os.path.join(os.path.dirname(__file__), "config.json")

app = Flask(__name__)

# ── 상태 ──────────────────────────────────────────────────────────
_state_lock = threading.Lock()
state = {
    "api_key":              "",
    "api_secret":           "",
    "running":              False,

    # 잠금
    "locked_today":         False,
    "locked_date":          "",
    "lock_reason":          "",     # "profit" | "loss" | ""

    # 잔액 / 포지션
    "balance":              0.0,
    "available":            0.0,
    "positions":            [],
    "last_update":          "",
    "ws_connected":         False,
    "error":                "",

    # 일일 추적
    "day_start_balance":    0.0,
    "day_start_date":       "",
    "today_pnl":            0.0,
    "today_pnl_pct":        0.0,
    "daily_target":         0.0,

    # ── 설정 1: 자동 손절 ──────────────────────────────
    "stop_loss_pct":        20,

    # ── 설정 2: 일일 수익 목표 ─────────────────────────
    "use_profit_pct":       False,  # False=복리 공식, True=직접 % 입력
    "daily_profit_pct":     5.0,    # 이 % 수익 달성 시 잠금

    # ── 설정 3: 일일 손실 한도 ─────────────────────────
    "daily_loss_enabled":   True,
    "daily_loss_pct":       10.0,   # 이 % 손실 시 잠금

    # ── 설정 4: 분할매수 ───────────────────────────────
    "split_entry_enabled":  True,
    "first_entry_pct":      10.0,   # 1차 진입 최대 % of balance
    "max_total_pct":        50.0,   # 전체 포지션 합산 명목가치 최대 % of balance

    # 통계
    "leverage_resets":      0,
    "sl_closes":            0,
    "entry_trims":          0,
}

_logs: list[str] = []
_thread:     threading.Thread | None = None
_ws_thread:  threading.Thread | None = None
_known_symbols: set = set()          # 현재 포지션 보유 심볼 (분할매수 감지용)


# ── 로그 ──────────────────────────────────────────────────────────
def _log(msg: str):
    ts    = datetime.now().strftime("%H:%M:%S")
    entry = f"[{ts}] {msg}"
    print(entry)
    _logs.insert(0, entry)
    del _logs[60:]


# ── 목표 계산 ─────────────────────────────────────────────────────
def _compound_target() -> float:
    """복리 공식 일일 목표 잔액"""
    start   = date.fromisoformat(GOAL_START_DATE)
    today   = date.today()
    elapsed = max(0, (today - start).days)
    mult    = (GOAL_END / GOAL_START) ** (1.0 / GOAL_DAYS)
    return round(GOAL_START * (mult ** elapsed), 2)


# ── 전체 청산 ─────────────────────────────────────────────────────
def _close_all(client: BinanceClient, reason: str = ""):
    positions = client.get_positions()
    if not positions:
        return
    for pos in positions:
        sym      = pos["symbol"]
        amt_str  = pos["positionAmt"]
        pos_side = pos.get("positionSide", "BOTH")
        try:
            client.cancel_all_orders(sym)
            client.close_position_market(sym, amt_str, pos_side)
            _log(f"청산 완료: {sym} ({amt_str})")
        except Exception as e:
            _log(f"청산 오류 {sym}: {e}")


# ── 분할매수: 1차 진입 초과 조정 ──────────────────────────────────
def _check_first_entry(client: BinanceClient, positions: list):
    """
    _known_symbols 에 없는 새 심볼 = 1차 진입.
    진입 금액이 잔액의 first_entry_pct% 초과 시 초과분 시장가 축소.
    기존 심볼 = 2차 이상 (물타기) → 제한 없음.
    """
    global _known_symbols

    current_symbols = {p["symbol"] for p in positions}

    if state["split_entry_enabled"] and not state["locked_today"]:
        balance = state["balance"]
        max_1st = balance * state["first_entry_pct"] / 100.0

        for pos in positions:
            sym = pos["symbol"]
            if sym in _known_symbols:
                continue          # 기존 포지션 → 물타기 허용

            amt_str = pos["positionAmt"]
            mark    = float(pos.get("markPrice", 0))
            amt     = abs(float(amt_str))
            if mark == 0 or amt == 0:
                continue

            notional = mark * amt
            if notional <= max_1st:
                continue          # 10% 이내 → OK

            # 초과분 계산 (positionAmt 소수점 정밀도 유지)
            amt_clean = amt_str.lstrip("-")
            decimals  = len(amt_clean.split(".")[1]) if "." in amt_clean else 0
            target_amt = math.floor(
                (max_1st / mark) * (10 ** decimals)
            ) / (10 ** decimals)
            excess_amt = round(amt - target_amt, decimals)

            if excess_amt <= 0:
                continue

            side     = "SELL" if float(amt_str) > 0 else "BUY"
            pos_side = pos.get("positionSide", "BOTH")
            excess_str = f"{excess_amt:.{decimals}f}"

            params: dict = {
                "symbol":   sym,
                "side":     side,
                "type":     "MARKET",
                "quantity": excess_str,
            }
            if pos_side != "BOTH":
                params["positionSide"] = pos_side
            else:
                params["reduceOnly"] = "true"

            try:
                client._request("POST", "/fapi/v1/order", params)
                with _state_lock:
                    state["entry_trims"] += 1
                _log(f"[분할매수] 1차 진입 {state['first_entry_pct']:.0f}% 초과 "
                     f"-> 초과분 {excess_str} 축소: {sym}")
            except Exception as e:
                _log(f"[분할매수] 축소 오류 {sym}: {e}")

    _known_symbols = current_symbols


# ── 분할매수: 총 노출 한도 초과 조정 ──────────────────────────────
def _check_total_exposure(client: BinanceClient, positions: list):
    """
    전체 포지션 명목가치 합계가 잔액의 max_total_pct% 초과 시
    가장 큰 포지션부터 초과분 시장가 축소.
    split_entry_enabled 와 연동.
    """
    if not state["split_entry_enabled"] or state["locked_today"]:
        return

    balance   = state["balance"]
    max_pct   = state["max_total_pct"]
    max_total = balance * max_pct / 100.0

    total_notional = sum(
        float(p.get("markPrice", 0)) * abs(float(p.get("positionAmt", 0)))
        for p in positions
    )

    if total_notional <= max_total:
        return

    excess = total_notional - max_total
    _log(f"[총노출] 합산 ${total_notional:.2f} > 한도 ${max_total:.2f} ({max_pct:.0f}%) "
         f"-> 초과 ${excess:.2f} 축소")

    # 가장 큰 포지션부터 초과분 축소
    sorted_pos = sorted(
        positions,
        key=lambda p: float(p.get("markPrice", 0)) * abs(float(p.get("positionAmt", 0))),
        reverse=True,
    )

    for pos in sorted_pos:
        if excess <= 0:
            break

        sym     = pos["symbol"]
        amt_str = pos["positionAmt"]
        mark    = float(pos.get("markPrice", 0))
        amt     = abs(float(amt_str))
        if mark == 0 or amt == 0:
            continue

        notional        = mark * amt
        reduce_notional = min(excess, notional)

        amt_clean  = amt_str.lstrip("-")
        decimals   = len(amt_clean.split(".")[1]) if "." in amt_clean else 0
        reduce_amt = math.floor(
            (reduce_notional / mark) * (10 ** decimals)
        ) / (10 ** decimals)

        if reduce_amt <= 0:
            continue

        side       = "SELL" if float(amt_str) > 0 else "BUY"
        pos_side   = pos.get("positionSide", "BOTH")
        reduce_str = f"{reduce_amt:.{decimals}f}"

        params: dict = {
            "symbol":   sym,
            "side":     side,
            "type":     "MARKET",
            "quantity": reduce_str,
        }
        if pos_side != "BOTH":
            params["positionSide"] = pos_side
        else:
            params["reduceOnly"] = "true"

        try:
            client._request("POST", "/fapi/v1/order", params)
            with _state_lock:
                state["entry_trims"] += 1
            _log(f"[총노출] {sym} {reduce_str} 축소 완료")
            excess -= reduce_notional
        except Exception as e:
            _log(f"[총노출] 축소 오류 {sym}: {e}")


# ── 시작 시 전체 심볼 레버리지 1x 스캔 ───────────────────────────
def _initial_leverage_sweep(client: BinanceClient):
    """
    가디언 시작 직후 모든 심볼의 레버리지를 조회해 1x 초과 시 일괄 변경.
    가디언 꺼진 상태에서 미리 고배율 설정해 둔 경우를 처리.
    """
    try:
        all_pos  = client._request("GET", "/fapi/v2/positionRisk")
        high_lev = [p for p in all_pos if int(p.get("leverage", 1)) > 1]
        if not high_lev:
            _log("[시작] 전체 레버리지 스캔 완료 - 모두 1x")
            return
        _log(f"[시작] 고배율 심볼 {len(high_lev)}개 감지 -> 1x 일괄 변경 중...")
        count = 0
        for p in high_lev:
            if not state["running"]:
                break
            sym = p["symbol"]
            try:
                client.set_leverage(sym, 1)
                count += 1
                with _state_lock:
                    state["leverage_resets"] += 1
            except Exception:
                pass
            time.sleep(0.05)   # Binance rate limit 방지
        _log(f"[시작] 레버리지 1x 완료: {count}개 심볼")
    except Exception as e:
        _log(f"[시작] 초기 레버리지 스캔 오류: {e}")


# ── WebSocket: 레버리지 즉시 감지 ─────────────────────────────────
def _force_leverage_1x(symbol: str, detected_lev: int):
    if state["locked_today"] or not state["running"]:
        return
    _log(f"[즉시] 레버리지 {detected_lev}x 감지: {symbol} -> 1x 강제")
    try:
        client = BinanceClient(state["api_key"], state["api_secret"])
        client.set_leverage(symbol, 1)
        with _state_lock:
            state["leverage_resets"] += 1
        _log(f"[즉시] 1x 완료: {symbol}")
    except Exception as e:
        _log(f"[즉시] 레버리지 오류 {symbol}: {e}")


def _ws_loop():
    while state["running"]:
        listen_key = None
        try:
            client     = BinanceClient(state["api_key"], state["api_secret"])
            listen_key = client.get_listen_key()
            _log("WebSocket 연결됨")

            def _keepalive():
                while state["running"] and listen_key:
                    time.sleep(WS_KEEPALIVE_SEC)
                    if not state["running"]:
                        break
                    try:
                        client.keepalive_listen_key(listen_key)
                    except Exception:
                        pass
            threading.Thread(target=_keepalive, daemon=True).start()

            def _on_message(ws, raw):
                try:
                    d   = json.loads(raw)
                    evt = d.get("e", "")
                    if evt == "ACCOUNT_CONFIG_UPDATE":
                        ac  = d.get("ac", {})
                        sym = ac.get("s")
                        lev = ac.get("l")
                        if sym and lev is not None and int(lev) > 1:
                            _force_leverage_1x(sym, int(lev))
                except Exception:
                    pass

            def _on_open(ws):
                with _state_lock:
                    state["ws_connected"] = True

            def _on_error(ws, err):
                _log(f"WS 오류: {err}")

            def _on_close(ws, *_):
                with _state_lock:
                    state["ws_connected"] = False

            ws = websocket.WebSocketApp(
                f"wss://fstream.binance.com/ws/{listen_key}",
                on_message=_on_message,
                on_error=_on_error,
                on_close=_on_close,
            )
            ws.on_open = _on_open
            ws.run_forever(ping_interval=30, ping_timeout=10)

        except Exception as e:
            with _state_lock:
                state["ws_connected"] = False
            _log(f"WS 재연결 대기: {e}")

        if state["running"]:
            time.sleep(5)

    with _state_lock:
        state["ws_connected"] = False


# ── 가디언 폴링 루프 ───────────────────────────────────────────────
def guardian_loop():
    _log("가디언 시작")
    # ── 시작 직후: 가디언 꺼진 상태에서 설정된 고배율 즉시 교정
    try:
        _initial_leverage_sweep(BinanceClient(state["api_key"], state["api_secret"]))
    except Exception as e:
        _log(f"초기화 오류: {e}")

    while state["running"]:
        try:
            client  = BinanceClient(state["api_key"], state["api_secret"])
            account = client.get_account()
            # totalMarginBalance = 지갑잔액 + 미실현손익 → 실제 총 자산 기준으로 손익 판단
            balance = float(account["totalMarginBalance"])
            avail   = float(account["availableBalance"])
            today   = date.today().isoformat()

            should_lock_close = False
            lock_reason       = ""

            with _state_lock:
                state["balance"]   = balance
                state["available"] = avail

                # ── 새 날 초기화 ──────────────────────────────────
                if state["locked_date"] != today:
                    if state["locked_today"]:
                        _log("새 날 시작 - 잠금 해제")
                    state["locked_today"]      = False
                    state["locked_date"]       = today
                    state["lock_reason"]       = ""
                    state["day_start_balance"] = balance
                    state["day_start_date"]    = today
                elif state["day_start_balance"] == 0:
                    state["day_start_balance"] = balance
                    state["day_start_date"]    = today

                # ── 오늘 손익 계산 ────────────────────────────────
                ds = state["day_start_balance"]
                if ds > 0:
                    state["today_pnl"]     = round(balance - ds, 2)
                    state["today_pnl_pct"] = round((balance - ds) / ds * 100, 2)

                # ── 일일 수익 목표 ────────────────────────────────
                if not state["locked_today"]:
                    if state["use_profit_pct"] and state["daily_profit_pct"] > 0 and ds > 0:
                        target = round(ds * (1 + state["daily_profit_pct"] / 100), 2)
                        state["daily_target"] = target
                        if balance >= target:
                            state["locked_today"] = True
                            lock_reason           = "profit"
                    else:
                        target = _compound_target()
                        state["daily_target"] = target
                        if balance >= target:
                            state["locked_today"] = True
                            lock_reason           = "profit"

                # ── 일일 손실 한도 ────────────────────────────────
                if (not state["locked_today"]
                        and state["daily_loss_enabled"]
                        and state["daily_loss_pct"] > 0
                        and ds > 0):
                    loss_floor = ds * (1 - state["daily_loss_pct"] / 100)
                    if balance <= loss_floor:
                        state["locked_today"] = True
                        lock_reason           = "loss"

                if lock_reason:
                    state["lock_reason"]  = lock_reason
                    state["locked_date"]  = today
                    should_lock_close     = True

            # ── 잠금 실행 ─────────────────────────────────────────
            if should_lock_close:
                reason_txt = "수익 목표 달성" if lock_reason == "profit" else "손실 한도 초과"
                _log(f"*** {reason_txt}! -> 오늘 거래 잠금 ***")
                _close_all(client, reason=reason_txt)

            # ── 포지션 조회 ───────────────────────────────────────
            positions = client.get_positions()
            pos_data  = []
            for p in positions:
                pos_data.append({
                    "symbol":      p["symbol"],
                    "side":        "LONG" if float(p["positionAmt"]) > 0 else "SHORT",
                    "positionSide": p.get("positionSide", "BOTH"),
                    "amt":         abs(float(p["positionAmt"])),
                    "positionAmt": p["positionAmt"],
                    "entryPrice":  float(p["entryPrice"]),
                    "markPrice":   float(p["markPrice"]),
                    "pnl":         round(float(p.get("unRealizedProfit", 0)), 4),
                    "leverage":    int(p.get("leverage", 1)),
                })
            with _state_lock:
                state["positions"] = pos_data

            # ── 잠금 중: 새 포지션 즉시 청산 ─────────────────────
            if state["locked_today"]:
                if positions:
                    _log("잠금 중 포지션 감지 -> 즉시 청산")
                    _close_all(client, reason="잠금 중")
                _known_symbols.clear()
            else:
                # ── 레버리지 1x 강제 (폴링 백업) ──────────────────
                for pos in positions:
                    if int(pos.get("leverage", 1)) > 1:
                        sym = pos["symbol"]
                        lev = int(pos["leverage"])
                        try:
                            client.set_leverage(sym, 1)
                            with _state_lock:
                                state["leverage_resets"] += 1
                            _log(f"[폴링] 레버리지 1x: {sym} ({lev}x)")
                        except Exception as e:
                            _log(f"레버리지 오류 {sym}: {e}")

                # ── 자동 손절 ─────────────────────────────────────
                stop_pct = state["stop_loss_pct"]
                for pos in positions:
                    pnl  = float(pos.get("unRealizedProfit", 0))
                    mark = float(pos.get("markPrice", 0))
                    amt  = abs(float(pos.get("positionAmt", 0)))
                    if pnl >= 0 or mark == 0 or amt == 0:
                        continue
                    notional = mark * amt
                    loss_pct = abs(pnl) / notional * 100
                    if loss_pct >= stop_pct:
                        sym      = pos["symbol"]
                        amt_str  = pos["positionAmt"]
                        pos_side = pos.get("positionSide", "BOTH")
                        try:
                            client.cancel_all_orders(sym)
                            client.close_position_market(sym, amt_str, pos_side)
                            with _state_lock:
                                state["sl_closes"] += 1
                            _log(f"자동 손절 {sym}: -{loss_pct:.1f}% (기준 {stop_pct}%)")
                        except Exception as e:
                            _log(f"손절 오류 {sym}: {e}")

                # ── 분할매수: 1차 진입 초과 체크 ─────────────────
                _check_first_entry(client, positions)

                # ── 분할매수: 총 노출 한도 초과 체크 ─────────────
                _check_total_exposure(client, positions)

            with _state_lock:
                state["last_update"] = datetime.now().strftime("%H:%M:%S")
                state["error"]       = ""

        except Exception as e:
            with _state_lock:
                state["error"] = str(e)
            _log(f"[오류] {e}")

        time.sleep(CHECK_INTERVAL)

    _log("가디언 종료")


# ── 설정 저장 / 로드 ───────────────────────────────────────────────
_CFG_KEYS = [
    "api_key", "api_secret",
    "stop_loss_pct",
    "use_profit_pct", "daily_profit_pct",
    "daily_loss_enabled", "daily_loss_pct",
    "split_entry_enabled", "first_entry_pct", "max_total_pct",
]

def _save_config():
    try:
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump({k: state[k] for k in _CFG_KEYS}, f)
    except Exception:
        pass


def _load_config():
    # 환경변수 우선 (Render 클라우드)
    env_key    = os.environ.get("BINANCE_API_KEY", "")
    env_secret = os.environ.get("BINANCE_API_SECRET", "")
    if env_key and env_secret:
        state["api_key"]    = env_key
        state["api_secret"] = env_secret
        sl = os.environ.get("STOP_LOSS_PCT", "")
        if sl.isdigit():
            state["stop_loss_pct"] = int(sl)
        _log("환경변수에서 API 키 로드")
        return
    # 로컬 config.json
    if not os.path.exists(CONFIG_FILE):
        return
    try:
        with open(CONFIG_FILE, encoding="utf-8") as f:
            cfg = json.load(f)
        for k in _CFG_KEYS:
            if k in cfg:
                state[k] = cfg[k]
        _log("설정 파일 로드 완료")
    except Exception:
        pass


# ── Flask 라우트 ───────────────────────────────────────────────────
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/status")
def api_status():
    with _state_lock:
        s = {k: v for k, v in state.items() if k not in ("api_key", "api_secret")}
        s["has_key"] = bool(state["api_key"] and state["api_secret"])
    s["logs"]            = list(_logs[:50])
    s["goal_start"]      = GOAL_START
    s["goal_end"]        = GOAL_END
    s["goal_days"]       = GOAL_DAYS
    s["goal_start_date"] = GOAL_START_DATE
    return jsonify(s)


@app.route("/api/settings", methods=["POST"])
def api_settings():
    data = request.json or {}
    with _state_lock:
        for k in ("api_key", "api_secret"):
            if data.get(k):
                state[k] = data[k].strip()
        # 숫자 설정
        int_keys   = ["stop_loss_pct"]
        float_keys = ["daily_profit_pct", "daily_loss_pct", "first_entry_pct", "max_total_pct"]
        bool_keys  = ["use_profit_pct", "daily_loss_enabled", "split_entry_enabled"]
        for k in int_keys:
            if k in data:
                state[k] = max(1, min(95, int(data[k])))
        for k in float_keys:
            if k in data:
                state[k] = max(0.1, min(99.9, float(data[k])))
        for k in bool_keys:
            if k in data:
                state[k] = bool(data[k])
    _save_config()
    return jsonify({"ok": True})


@app.route("/api/toggle", methods=["POST"])
def api_toggle():
    global _thread, _ws_thread
    with _state_lock:
        if not state["api_key"] or not state["api_secret"]:
            return jsonify({"ok": False, "error": "API 키를 먼저 입력하세요"})
        state["running"] = not state["running"]
        running = state["running"]
    if running:
        _thread    = threading.Thread(target=guardian_loop, daemon=True)
        _ws_thread = threading.Thread(target=_ws_loop,     daemon=True)
        _thread.start()
        _ws_thread.start()
    return jsonify({"ok": True, "running": running})


@app.route("/api/close_all", methods=["POST"])
def api_close_all():
    try:
        client = BinanceClient(state["api_key"], state["api_secret"])
        _close_all(client, reason="수동 전체 청산")
        return jsonify({"ok": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


@app.route("/api/reset_lock", methods=["POST"])
def api_reset_lock():
    with _state_lock:
        state["locked_today"] = False
        state["lock_reason"]  = ""
    _log("잠금 수동 해제")
    return jsonify({"ok": True})


@app.route("/api/myip")
def api_myip():
    import urllib.request
    try:
        ip = urllib.request.urlopen(
            "https://api.ipify.org", timeout=5
        ).read().decode().strip()
        return jsonify({"ip": ip, "msg": "이 IP를 바이낸스 API 키에 등록하세요"})
    except Exception as e:
        return jsonify({"ip": "확인 실패", "error": str(e)})


# ── 진입점 ────────────────────────────────────────────────────────
if __name__ == "__main__":
    _load_config()
    port = int(os.environ.get("PORT", 5000))
    print("=" * 50)
    print("  Binance Guard 실행 중")
    print(f"  http://localhost:{port}")
    print("=" * 50)
    app.run(host="0.0.0.0", port=port, debug=False)
