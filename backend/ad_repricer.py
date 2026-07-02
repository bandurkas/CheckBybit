"""Updates our P2P ad price via POST /v5/p2p/item/update.

Confirmed: {"id": "<ad_id>", "price": "<price_str>"} is sufficient.
Price MUST be a string. No 2FA challenge — HMAC signature is enough.

Safety guards:
  - enabled flag: off by default, toggled via /api/auto-reprice
  - cooldown_sec: minimum seconds between two reprices of the same ad
  - max_delta_idr: refuse if recommended price deviates > this from current
"""
import time


class AdRepricer:
    def __init__(self, client, cooldown_sec: int = 90, max_delta_idr: float = 100):
        self.client = client
        self.enabled = False
        self.cooldown_sec = cooldown_sec
        self.max_delta_idr = max_delta_idr
        self._last_reprice_at: dict[str, float] = {}  # ad_id -> unix ts
        self.last_result: dict = {}  # for dashboard display

    def _cooldown_ok(self, ad_id: str) -> bool:
        return time.time() - self._last_reprice_at.get(ad_id, 0) >= self.cooldown_sec

    def reprice(self, ad_id: str, current_price: float, new_price: float) -> tuple[bool, str]:
        """Attempt to reprice. Returns (ok, message)."""
        if not self.enabled:
            return False, "repricer disabled"
        if not self._cooldown_ok(ad_id):
            wait = int(self.cooldown_sec - (time.time() - self._last_reprice_at.get(ad_id, 0)))
            return False, f"cooldown: {wait}s remaining"
        delta = abs(new_price - current_price)
        if delta > self.max_delta_idr:
            return False, f"delta {delta:.0f} > max {self.max_delta_idr}"
        if delta < 1:
            return False, "price unchanged"

        try:
            resp = self.client.signed_post("/v5/p2p/item/update", {
                "id": ad_id,
                "price": str(int(new_price)),
            })
            rc = resp.get("ret_code") if "ret_code" in resp else resp.get("retCode")
            if rc == 0:
                self._last_reprice_at[ad_id] = time.time()
                msg = f"{current_price:.0f} → {new_price:.0f} IDR"
                self.last_result = {"ok": True, "msg": msg, "ts": time.time()}
                return True, msg
            else:
                err = resp.get("ret_msg") or resp.get("retMsg") or str(rc)
                self.last_result = {"ok": False, "msg": err, "ts": time.time()}
                return False, f"API error: {err}"
        except Exception as e:
            self.last_result = {"ok": False, "msg": str(e), "ts": time.time()}
            return False, str(e)
