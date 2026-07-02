"""Bybit P2P HTTP client — direct HMAC-SHA256 signing, no SDK.

Two access paths:
  * `online_ads(side)` — the public USDT/IDR order book. Uses the *unsigned*
    internal endpoint api2.bybit.com/fiat/otc/item/online (works today, no key
    permission needed; ~8s cold latency, fast when warm). This is what Phase 1
    monitoring runs on until the Boba1 key gets P2P permission.
  * `signed_post(path, body)` / `signed_get(path, params)` — HMAC-signed calls
    to api.bybit.com/v5/* for my-ads / orders / balance (needs P2P permission).
    Signing mirrors Check/backend/balance_remote.py, per the Bybit v5 scheme:
        sign_str = timestamp + api_key + recv_window + (query_string OR raw_json_body)
        sign     = hmac_sha256(secret, sign_str).hexdigest()
    GET signs the urlencoded query; POST signs the *exact* raw JSON body string
    that is also sent as the request body.

The Mac cannot reach Bybit (TLS blocked) — this only runs on VPS3.
"""
import hashlib
import hmac
import json
import os
import time
import urllib.parse

import httpx

# Fast, documented, SDK-aligned host for signed v5 P2P calls.
SIGNED_BASE = "https://api.bybit.com"
# Internal unsigned host that serves the public P2P order book without a key.
PUBLIC_ONLINE_URL = "https://api2.bybit.com/fiat/otc/item/online"

TOKEN = "USDT"
CURRENCY = "IDR"
RECV_WINDOW = "5000"

# side semantics on Bybit's feed:
#   side "0" = BUY ads  (merchants buying USDT = bids), returned DESC (highest bid first)
#   side "1" = SELL ads (merchants selling USDT = asks), returned ASC (lowest ask first)
SIDE_BUY = "0"
SIDE_SELL = "1"


class BybitP2PClient:
    def __init__(self, api_key: str = "", api_secret: str = "", timeout: float = 30.0):
        self.api_key = api_key
        self.api_secret = api_secret
        self._client = httpx.Client(timeout=timeout)

    # ---- public (unsigned) -------------------------------------------------
    def online_ads(self, side: str, size: int = 20, page: int = 1, amount: str = ""):
        """One page of the public order book for the given side. Returns the raw
        list of ad dicts (result.items), or [] on any error. No key needed."""
        payload = {
            "tokenId": TOKEN,
            "currencyId": CURRENCY,
            "payment": [],
            "side": side,
            "size": str(size),
            "page": str(page),
            "amount": amount,
        }
        try:
            r = self._client.post(
                PUBLIC_ONLINE_URL,
                headers={"Content-Type": "application/json"},
                content=json.dumps(payload),
            )
            r.raise_for_status()
            body = r.json()
        except Exception as e:
            print(f"[bybit_client] online_ads side={side} error: {e}")
            return []
        if body.get("ret_code") != 0:
            print(f"[bybit_client] online_ads side={side} ret_code={body.get('ret_code')} {body.get('ret_msg')}")
            return []
        return (body.get("result") or {}).get("items") or []

    def online_ads_pages(self, side: str, pages: int = 3, size: int = 50):
        """Several pages concatenated — used to locate our own ad deep in the
        ladder and to know the total ladder length for a rank denominator."""
        out = []
        for p in range(1, pages + 1):
            items = self.online_ads(side, size=size, page=p)
            if not items:
                break
            out.extend(items)
            if len(items) < size:
                break
        return out

    # ---- signed (needs P2P permission on the key) --------------------------
    def _sign(self, ts: str, payload_str: str) -> str:
        sign_str = ts + self.api_key + RECV_WINDOW + payload_str
        return hmac.new(self.api_secret.encode(), sign_str.encode(), hashlib.sha256).hexdigest()

    def _headers(self, ts: str, sig: str) -> dict:
        return {
            "X-BAPI-API-KEY": self.api_key,
            "X-BAPI-TIMESTAMP": ts,
            "X-BAPI-SIGN": sig,
            "X-BAPI-SIGN-TYPE": "2",
            "X-BAPI-RECV-WINDOW": RECV_WINDOW,
            "Content-Type": "application/json",
        }

    def signed_get(self, path: str, params: dict = None):
        if not self.api_key:
            raise RuntimeError("signed_get requires an API key (P2P permission).")
        params = dict(params or {})
        qs = urllib.parse.urlencode(params)
        ts = str(int(time.time() * 1000))
        sig = self._sign(ts, qs)
        url = f"{SIGNED_BASE}{path}" + (f"?{qs}" if qs else "")
        r = self._client.get(url, headers=self._headers(ts, sig))
        r.raise_for_status()
        return r.json()

    def signed_post(self, path: str, body: dict = None):
        if not self.api_key:
            raise RuntimeError("signed_post requires an API key (P2P permission).")
        # The signed string and the sent body must be byte-identical.
        body_str = json.dumps(body or {}, separators=(",", ":"))
        ts = str(int(time.time() * 1000))
        sig = self._sign(ts, body_str)
        r = self._client.post(
            f"{SIGNED_BASE}{path}",
            headers=self._headers(ts, sig),
            content=body_str,
        )
        r.raise_for_status()
        return r.json()

    # convenience wrappers for the documented P2P endpoints (Phase 1 read-only)
    def my_ads(self):
        """POST /v5/p2p/item/personal/list — our own ads with their ad `id`."""
        return self.signed_post("/v5/p2p/item/personal/list", {})

    def completed_orders(self, page: int = 1, size: int = 50):
        """POST /v5/p2p/order/simplifyList — completed orders for FIFO P&L."""
        return self.signed_post("/v5/p2p/order/simplifyList", {"page": page, "size": size})

    def whoami(self):
        """GET /v5/user/query-api — cheap signed call to prove the key works."""
        return self.signed_get("/v5/user/query-api", {})

    def close(self):
        self._client.close()


def client_from_env():
    """Build a client from CHECK_BYBIT_API_KEY / _SECRET (blank = public-only)."""
    from dotenv import load_dotenv
    load_dotenv()
    return BybitP2PClient(
        api_key=os.environ.get("CHECK_BYBIT_API_KEY", ""),
        api_secret=os.environ.get("CHECK_BYBIT_API_SECRET", ""),
    )


if __name__ == "__main__":
    c = client_from_env()
    asks = c.online_ads(SIDE_SELL, size=5)  # merchants selling USDT (asks)
    bids = c.online_ads(SIDE_BUY, size=5)   # merchants buying USDT  (bids)
    print("best ask (lowest sell):", asks[0]["price"] if asks else None)
    print("best bid (highest buy):", bids[0]["price"] if bids else None)
    print(f"ladder depth: asks={len(asks)} bids={len(bids)}")
    if c.api_key:
        try:
            print("whoami:", c.whoami())
        except Exception as e:
            print("signed call failed (P2P perm not on yet?):", e)
