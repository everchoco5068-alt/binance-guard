"""
Binance Futures Guard
- 레버리지 1x 강제 (WebSocket 즉시 감지 + 10초 폴링 이중 보호)
- 자동 손절: 손실 > stop_loss_pct% 시 시장가 청산
- 일일 목표 달성 시 전체 청산 + 당일 거래 잠금
- 목표: $65 -> $65,000  (2026-04-04 ~ 2026-12-31, 271일)
"""
import os
import sys
import json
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
CHECK_INTERVAL    = 10          # 초 (손절·잔액 체크용 폴링)
WS_KEEPALIVE_SEC  = 25 * 60    # 25분마다 listenKey 연장

CONFIG_FILE = os.path.join(os.path.dirname(__file__), "config.json")

app = Flask(__name__)

# ── 상태 ──────────────────────────────────────────────────────────
_state_lock = threading.Lock()
state = {
    "api_key":        "",
    "api_secret":     "",
    "running":        False,
    "locked_today":   False,
    "locked_date":    "",
    "stop_loss_pct":  20,
    "balance":        0.0,
    "available":      0.0,
    "positions":      [],
    "last_update":    "",
    "daily_target":   0.0,
    "leverage_resets": 0,
    "sl_closes":      0,
    "ws_connected":   False,
    "error":          "",
}

_logs: list[str] = []
_thread:    threading.Thread | None = None
_ws_thread: threading.Thread | None = None


# ── 유틸 ──────────────────────────────────────────────────────────
def _log(msg: str):
    ts    = datetime.now().strftime("%H:%M:%S")
    entry = f"[{ts}] {msg}"
    print(entry)
    _logs.insert(0, entry)
    del _logs[60:]


def _daily_target() -> float:
    start   = date.fromisoformat(GOAL_START_DATE)
    today   = date.today()
    elapsed = max(0, (today - start).days)
    mult    = (GOAL_END / GOAL_START) ** (1.0 / GOAL_DAYS)
    return round(GOAL_START * (mult ** elapsed), 2)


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


# ── WebSocket: 레버리지 즉시 감지 ─────────────────────────────────
def _force_leverage_1x(symbol: str, detected_lev: int):
    """레버리지 변경 감지 즉시 호출 - API로 1x 강제"""
    if state["locked_today"] or not state["running"]:
        return
    _log(f"[즉시] 레버리지 변경 감지: {symbol} {detected_lev}x -> 1x 강제")
    try:
        client = BinanceClient(state["api_key"], state["api_secret"])
        client.set_leverage(symbol, 1)
        with _state_lock:
            state["leverage_resets"] += 1
        _log(f"[즉시] 레버리지 1x 완료: {symbol}")
    except Exception as e:
        _log(f"[즉시] 레버리지 오류 {symbol}: {e}")


def _ws_loop():
    """
    Binance User Data Stream WebSocket.
    ACCOUNT_CONFIG_UPDATE 이벤트로 레버리지 변경을 즉시 (< 1초) 감지.
    끊기면 자동 재연결.
    """
    while state["running"]:
        listen_key = None
        try:
            client     = BinanceClient(state["api_key"], state["api_secret"])
            listen_key = client.get_listen_key()
            _log("WebSocket 연결됨 (레버리지 실시간 감시)")

            # ── listenKey 25분마다 연장 ──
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

            # ── WebSocket 콜백 ──
            def _on_message(ws, raw):
                try:
                    d = json.loads(raw)
                    evt = d.get("e", "")
                    if evt == "ACCOUNT_CONFIG_UPDATE":
                        # 레버리지 변경 이벤트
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
                _log(f"WebSocket 오류: {err}")

            def _on_close(ws, *_):
                with _state_lock:
                    state["ws_connected"] = False

            ws = websocket.WebSocketApp(
                f"wss://fstream.binance.com/ws/{listen_key}",
                on_open=_on_message and _on_open,   # _on_open 바인딩
                on_message=_on_message,
                on_error=_on_error,
                on_close=_on_close,
            )
            # on_open 별도 설정
            ws.on_open = _on_open
            ws.run_forever(ping_interval=30, ping_timeout=10)

        except Exception as e:
            with _state_lock:
                state["ws_connected"] = False
            _log(f"WebSocket 재연결 대기 (5초): {e}")

        if state["running"]:
            time.sleep(5)   # 재연결 전 대기

    with _state_lock:
        state["ws_connected"] = False
    _log("WebSocket 루프 종료")


# ── 가디언 폴링 루프 (손절·잔액·이중 레버리지 체크) ──────────────
def guardian_loop():
    _log("가디언 시작 (폴링 10초)")
    while state["running"]:
        try:
            client  = BinanceClient(state["api_key"], state["api_secret"])
            account = client.get_account()
            balance = float(account["totalWalletBalance"])
            avail   = float(account["availableBalance"])
            today   = date.today().isoformat()

            should_lock_close = False
            target = _daily_target()

            with _state_lock:
                state["balance"]      = balance
                state["available"]    = avail
                state["daily_target"] = target

                if state["locked_date"] != today:
                    if state["locked_today"]:
                        _log("새 날 시작 - 일일 잠금 해제")
                    state["locked_today"] = False
                    state["locked_date"]  = today

                if not state["locked_today"] and balance >= target:
                    state["locked_today"]  = True
                    state["locked_date"]   = today
                    should_lock_close      = True

            if should_lock_close:
                _log(f"*** 일일 목표 달성! ${balance:.2f} >= ${target:.2f} ***")
                _close_all(client, reason="일일 목표 달성")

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

            if state["locked_today"]:
                if positions:
                    _log("잠금 중 포지션 감지 -> 즉시 청산")
                    _close_all(client, reason="잠금 중 강제")
            else:
                # 레버리지 이중 체크 (WebSocket 놓친 경우 백업)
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

                # 자동 손절
                stop_pct = state["stop_loss_pct"]
                for pos in positions:
                    pnl      = float(pos.get("unRealizedProfit", 0))
                    mark     = float(pos.get("markPrice", 0))
                    amt      = abs(float(pos.get("positionAmt", 0)))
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

            with _state_lock:
                state["last_update"] = datetime.now().strftime("%H:%M:%S")
                state["error"]       = ""

        except Exception as e:
            with _state_lock:
                state["error"] = str(e)
            _log(f"[오류] {e}")

        time.sleep(CHECK_INTERVAL)

    _log("가디언 폴링 종료")


# ── 설정 ──────────────────────────────────────────────────────────
def _save_config():
    try:
        with open(CONFIG_FILE, "w", encoding="utf-8") as f:
            json.dump({
                "api_key":       state["api_key"],
                "api_secret":    state["api_secret"],
                "stop_loss_pct": state["stop_loss_pct"],
            }, f)
    except Exception:
        pass


def _load_config():
    # Render 등 클라우드: 환경변수에서 API 키 우선 로드
    env_key    = os.environ.get("BINANCE_API_KEY", "")
    env_secret = os.environ.get("BINANCE_API_SECRET", "")
    env_sl     = os.environ.get("STOP_LOSS_PCT", "")
    if env_key and env_secret:
        state["api_key"]    = env_key
        state["api_secret"] = env_secret
        if env_sl.isdigit():
            state["stop_loss_pct"] = int(env_sl)
        _log("환경변수에서 API 키 로드 완료")
        return
    # 로컬 실행: config.json 파일에서 로드
    if not os.path.exists(CONFIG_FILE):
        return
    try:
        with open(CONFIG_FILE, encoding="utf-8") as f:
            cfg = json.load(f)
        state["api_key"]       = cfg.get("api_key", "")
        state["api_secret"]    = cfg.get("api_secret", "")
        state["stop_loss_pct"] = cfg.get("stop_loss_pct", 20)
        _log("설정 로드 완료")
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
    s["logs"]           = list(_logs[:50])
    s["goal_start"]     = GOAL_START
    s["goal_end"]       = GOAL_END
    s["goal_days"]      = GOAL_DAYS
    s["goal_start_date"] = GOAL_START_DATE
    return jsonify(s)


@app.route("/api/settings", methods=["POST"])
def api_settings():
    data = request.json or {}
    with _state_lock:
        for k in ("api_key", "api_secret"):
            if data.get(k):
                state[k] = data[k].strip()
        if "stop_loss_pct" in data:
            state["stop_loss_pct"] = max(5, min(95, int(data["stop_loss_pct"])))
    _save_config()
    return jsonify({"ok": True})


@app.route("/api/toggle", methods=["POST"])
def api_toggle():
    global _thread, _ws_thread
    with _state_lock:
        if not state["api_key"] or not state["api_secret"]:
            return jsonify({"ok": False, "error": "API 키를 먼저 입력하세요 (설정 버튼)"})
        state["running"] = not state["running"]
        running = state["running"]

    if running:
        _thread = threading.Thread(target=guardian_loop, daemon=True)
        _thread.start()
        _ws_thread = threading.Thread(target=_ws_loop, daemon=True)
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
    _log("일일 잠금 수동 해제")
    return jsonify({"ok": True})


@app.route("/api/myip")
def api_myip():
    """서버의 현재 외부 IP 반환 — 바이낸스 API 키 IP 등록에 사용"""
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
    print("=" * 55)
    print("  Binance Guard 실행 중")
    print("  PC:      http://localhost:5000")
    print("  서버/핸드폰: http://<IP>:5000")
    print("=" * 55)
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)
