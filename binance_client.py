"""Binance USDT Futures REST API 클라이언트"""
import hashlib
import hmac
import time
import requests
from urllib.parse import urlencode

FAPI_BASE = "https://fapi.binance.com"


class BinanceClient:
    def __init__(self, api_key: str, api_secret: str):
        self.api_key    = api_key
        self.api_secret = api_secret
        self.session    = requests.Session()
        self.session.headers.update({"X-MBX-APIKEY": api_key})

    # ── 서명 ──────────────────────────────────────────────────────
    def _sign(self, params: dict) -> str:
        query = urlencode(params)
        return hmac.new(
            self.api_secret.encode("utf-8"),
            query.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    def _request(self, method: str, path: str, params: dict = None):
        p = dict(params or {})
        p["timestamp"] = int(time.time() * 1000)
        p["signature"] = self._sign(p)
        url = f"{FAPI_BASE}{path}"

        if method in ("GET", "DELETE"):
            r = self.session.request(method, url, params=p, timeout=10)
        else:
            r = self.session.request(method, url, data=p, timeout=10)

        data = r.json()
        # code -2011: no orders (cancel all 시 정상) → 무시
        if isinstance(data, dict) and "code" in data and data["code"] not in (200, -2011):
            raise Exception(f"{data.get('msg', '알 수 없는 오류')} [code={data.get('code')}]")
        r.raise_for_status()
        return data

    # ── 계좌 ──────────────────────────────────────────────────────
    def get_account(self) -> dict:
        return self._request("GET", "/fapi/v2/account")

    # ── 포지션 ────────────────────────────────────────────────────
    def get_positions(self) -> list:
        """positionAmt != 0 인 것만 반환"""
        data = self._request("GET", "/fapi/v2/positionRisk")
        return [p for p in data if float(p.get("positionAmt", 0)) != 0]

    # ── 레버리지 ──────────────────────────────────────────────────
    def set_leverage(self, symbol: str, leverage: int) -> dict:
        return self._request("POST", "/fapi/v1/leverage",
                             {"symbol": symbol, "leverage": leverage})

    # ── 주문 ──────────────────────────────────────────────────────
    def cancel_all_orders(self, symbol: str) -> dict:
        try:
            return self._request("DELETE", "/fapi/v1/allOpenOrders",
                                 {"symbol": symbol})
        except Exception:
            return {}

    # ── User Data Stream (WebSocket 레버리지 실시간 감지용) ────────
    def get_listen_key(self) -> str:
        """User Data Stream listenKey 발급"""
        data = self._request("POST", "/fapi/v1/listenKey")
        return data["listenKey"]

    def keepalive_listen_key(self, listen_key: str):
        """listenKey 유효 시간 연장 (30분마다 호출 필요)"""
        self._request("PUT", "/fapi/v1/listenKey", {"listenKey": listen_key})

    def close_position_market(self, symbol: str,
                               position_amt_str: str,
                               position_side: str = "BOTH") -> dict:
        """
        positionAmt 문자열 그대로 받아 시장가로 청산.
        Hedge Mode 계좌는 positionSide 를 명시해야 함.
        """
        amt = float(position_amt_str)
        if amt == 0:
            return {}
        side  = "SELL" if amt > 0 else "BUY"
        qty   = position_amt_str.lstrip("-")   # 원본 소수 정밀도 유지

        params: dict = {
            "symbol":   symbol,
            "side":     side,
            "type":     "MARKET",
            "quantity": qty,
        }
        if position_side != "BOTH":
            # Hedge Mode: positionSide 필요, reduceOnly 와 함께 사용 불가
            params["positionSide"] = position_side
        else:
            params["reduceOnly"] = "true"

        return self._request("POST", "/fapi/v1/order", params)
