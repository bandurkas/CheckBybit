"""Polls pending P2P orders so auto_reprice_loop can gate on them.
A pending order means a buyer is currently paying — repricing now would
cause a price mismatch or confuse the counterparty, so we skip that tick.
"""
import time


class OrderWatcher:
    def __init__(self, client):
        self.client = client
        self._pending: list = []
        self._updated_at: float = 0.0

    def refresh(self):
        if not self.client.api_key:
            return
        try:
            resp = self.client.signed_post("/v5/p2p/order/pending/simplifyList",
                                           {"page": 1, "size": 10})
            rc = resp.get("ret_code") if "ret_code" in resp else resp.get("retCode")
            if rc == 0:
                result = resp.get("result") or {}
                self._pending = result.get("items") or result.get("list") or []
            self._updated_at = time.time()
        except Exception as e:
            print(f"[order_watcher] refresh error: {e}")

    def has_pending(self) -> bool:
        return len(self._pending) > 0

    @property
    def pending(self):
        return list(self._pending)
