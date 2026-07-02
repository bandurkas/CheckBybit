"""Polls the Bybit P2P order book (USDT/IDR) via the public unsigned feed and
builds an OrderBookSnapshot identical in shape to the Binance Check watcher, so
the advisor / dashboard logic ports over unchanged.

Bybit side mapping (see bybit_client):
  side "1" = merchants SELLING USDT (asks)  -> snapshot.buy_ads  (where YOU buy),  ASC
  side "0" = merchants BUYING  USDT (bids)  -> snapshot.sell_ads (where YOU sell), DESC

No browser / CDP here (Bybit has no bot-wall) — a background thread polls HTTP.
Runs on VPS3 only (the Mac can't reach Bybit).
"""
import threading
import time
from collections import deque
from dataclasses import dataclass, field

from bybit_client import BybitP2PClient, SIDE_BUY, SIDE_SELL, client_from_env
import os

TICK = 1  # IDR, smallest price increment (currency scale=0 -> integer prices)
# Serra = Boba1's Bybit account; her ad shows up in the public feed by userId,
# so we can rank our own ad without the signed key (Phase 1).
MY_USER_ID = os.environ.get("CHECK_BYBIT_USER_ID", "333699577")
MY_AD_CHECK_INTERVAL = 10.0
PRICE_HISTORY_MAX_AGE_SEC = 15 * 60


@dataclass
class OrderBookSnapshot:
    # --- copied verbatim from Check/backend/market_watcher.py (I/O-free crown jewel) ---
    timestamp: float = field(default_factory=time.time)
    buy_ads: list = field(default_factory=list)   # ads where YOU would BUY (merchants selling)
    sell_ads: list = field(default_factory=list)  # ads where YOU would SELL (merchants buying)

    @property
    def best_buy_price(self):
        return self.buy_ads[0]["price"] if self.buy_ads else None

    @property
    def best_sell_price(self):
        return self.sell_ads[0]["price"] if self.sell_ads else None

    @staticmethod
    def _robust_price(ads, n=3):
        if not ads:
            return None
        prices = sorted(a["price"] for a in ads[:n])
        mid = len(prices) // 2
        if len(prices) % 2:
            return prices[mid]
        return (prices[mid - 1] + prices[mid]) / 2

    @property
    def robust_buy_price(self):
        return self._robust_price(self.buy_ads)

    @property
    def robust_sell_price(self):
        return self._robust_price(self.sell_ads)

    @property
    def spread_idr(self):
        if self.robust_buy_price is None or self.robust_sell_price is None:
            return None
        return self.robust_buy_price - self.robust_sell_price

    @property
    def spread_pct(self):
        if not self.spread_idr or not self.robust_sell_price:
            return None
        mid = (self.robust_buy_price + self.robust_sell_price) / 2
        return (self.spread_idr / mid) * 100

    def recommended_prices(self):
        rec = {}
        if self.robust_buy_price is not None:
            rec["sell_usdt_at"] = self.robust_buy_price - TICK
        if self.robust_sell_price is not None:
            rec["buy_usdt_at"] = self.robust_sell_price + TICK
        return rec

    def rank5_sell_price(self):
        ads = self.buy_ads
        entry = ads[4] if len(ads) >= 5 else (ads[-1] if ads else None)
        return entry["price"] if entry else None

    def rank5_buy_price(self):
        ads = self.sell_ads
        entry = ads[4] if len(ads) >= 5 else (ads[-1] if ads else None)
        return entry["price"] if entry else None


def _map_ad(item: dict) -> dict:
    """Bybit online-ad item -> the row shape OrderBookSnapshot expects."""
    return {
        "price": float(item["price"]),
        "available": float(item.get("lastQuantity") or item.get("quantity") or 0),
        "min_limit": float(item.get("minAmount") or 0),
        "max_limit": float(item.get("maxAmount") or 0),
        "merchant": item.get("nickName", "?"),
        "user_id": str(item.get("userId", "")),
        # reputation (Bybit-only, informational; used for equal-price tiebreak insight)
        "order_num": item.get("orderNum"),
        "finish_num": item.get("finishNum"),
        "exec_rate": item.get("recentExecuteRate"),
    }


class MarketWatcher:
    def __init__(self, poll_interval: float = 6.0):
        self.poll_interval = poll_interval
        self.latest = OrderBookSnapshot()
        self._client = client_from_env()
        self._running = False
        # my ad on each side (rank within that side's ladder), or None
        self.my_sell_ad = None   # my ad to SELL USDT  (Bybit side=1 ladder)
        self.my_buy_ad = None    # my ad to BUY  USDT  (Bybit side=0 ladder)
        self.my_ads_updated_at = 0.0
        self.my_sell_ad_changed_at = 0.0
        self.my_buy_ad_changed_at = 0.0
        self._price_history = deque()  # [(ts, robust_buy_price, robust_sell_price), ...]

    def poll_once(self):
        # side=1 -> asks (you buy from them); side=0 -> bids (you sell to them)
        asks = [_map_ad(i) for i in self._client.online_ads(SIDE_SELL, size=20)]
        bids = [_map_ad(i) for i in self._client.online_ads(SIDE_BUY, size=20)]
        asks.sort(key=lambda r: r["price"])                  # cheapest ask first
        bids.sort(key=lambda r: r["price"], reverse=True)    # highest bid first
        self.latest = OrderBookSnapshot(buy_ads=asks, sell_ads=bids)
        self._record_price_history(self.latest)
        return self.latest

    def _record_price_history(self, snap):
        now = snap.timestamp
        self._price_history.append((now, snap.robust_buy_price, snap.robust_sell_price))
        while self._price_history and now - self._price_history[0][0] > PRICE_HISTORY_MAX_AGE_SEC:
            self._price_history.popleft()

    def price_trend_idr_per_min(self, side, lookback_min=10):
        if len(self._price_history) < 2:
            return None
        idx = 1 if side == "buy" else 2
        now = self._price_history[-1][0]
        current_price = self._price_history[-1][idx]
        cutoff = now - lookback_min * 60
        oldest_in_window = next((p for p in self._price_history if p[0] >= cutoff), None)
        if oldest_in_window is None or current_price is None or oldest_in_window[idx] is None:
            return None
        elapsed_min = (now - oldest_in_window[0]) / 60
        if elapsed_min < 0.5:
            return None
        return (current_price - oldest_in_window[idx]) / elapsed_min

    def price_velocity_idr_per_min(self, side, lookback_min=10):
        trend = self.price_trend_idr_per_min(side, lookback_min)
        return abs(trend) if trend is not None else None

    def _find_my_ad_on_side(self, side: str):
        """Find our ad on the given side.

        Signed path (preferred when key has P2P perm): call item/personal/list
        to get the ad with its `id` (needed for Phase 2 reprice), then count
        rank against the public ladder (20 entries ≈ top of book is enough).

        Fallback (no key): scan the public ladder for MY_USER_ID.
        """
        if self._client.api_key:
            resp = self._client.my_ads()
            rc = resp.get("ret_code") if "ret_code" in resp else resp.get("retCode")
            if rc == 0:
                items = (resp.get("result") or {}).get("items") or []
                # Bybit ad status: 10=ONLINE (active), 20=OFFLINE (paused)
                # Filter by showStatus for clarity; side is int in signed response.
                my_item = next(
                    (it for it in items
                     if str(it.get("side")) == side
                     and it.get("showStatus") == "ONLINE"),
                    None,
                )
                if my_item is not None:
                    row = _map_ad(my_item)
                    row["ad_id"] = my_item.get("id")
                    # Compute rank: scan enough pages to find our actual position
                    public = self._client.online_ads_pages(side, pages=4, size=20)
                    price = row["price"]
                    if side == SIDE_BUY:   # BUY ads DESC: better = higher
                        rank = sum(1 for a in public if float(a.get("price", 0)) > price) + 1
                    else:                   # SELL ads ASC: better = lower
                        rank = sum(1 for a in public if float(a.get("price", 0)) < price) + 1
                    row["rank"] = rank
                    row["total"] = len(public)
                    return row
                return None  # no active ad on this side

        # Fallback: public ladder scan (slower; no ad_id)
        items = self._client.online_ads_pages(side, pages=4, size=20)
        for i, item in enumerate(items):
            if str(item.get("userId", "")) == MY_USER_ID:
                row = _map_ad(item)
                row["rank"] = i + 1
                row["total"] = len(items)
                row["ad_id"] = item.get("id")
                return row
        return None

    @staticmethod
    def _price_changed(old_ad, new_ad):
        old_price = old_ad["price"] if old_ad else None
        new_price = new_ad["price"] if new_ad else None
        return old_price != new_price

    def _refresh_my_ads(self):
        new_sell_ad = self._find_my_ad_on_side(SIDE_SELL)   # my SELL-USDT ad
        if self._price_changed(self.my_sell_ad, new_sell_ad):
            self.my_sell_ad_changed_at = time.time()
        self.my_sell_ad = new_sell_ad

        new_buy_ad = self._find_my_ad_on_side(SIDE_BUY)     # my BUY-USDT ad
        if self._price_changed(self.my_buy_ad, new_buy_ad):
            self.my_buy_ad_changed_at = time.time()
        self.my_buy_ad = new_buy_ad
        self.my_ads_updated_at = time.time()

    def _book_loop(self):
        while self._running:
            try:
                self.poll_once()
            except Exception as e:
                print(f"[market_watcher] poll error: {e}")
            time.sleep(self.poll_interval)

    def _my_ad_loop(self):
        while self._running:
            try:
                self._refresh_my_ads()
            except Exception as e:
                print(f"[market_watcher] my-ad check error: {e}")
            time.sleep(MY_AD_CHECK_INTERVAL)

    def start(self):
        """Launch both poll loops as daemon threads (returns immediately)."""
        self._running = True
        threading.Thread(target=self._book_loop, daemon=True).start()
        threading.Thread(target=self._my_ad_loop, daemon=True).start()

    def stop(self):
        self._running = False


if __name__ == "__main__":
    w = MarketWatcher()
    snap = w.poll_once()
    print("best buy (you pay, lowest ask):", snap.best_buy_price)
    print("best sell (you receive, highest bid):", snap.best_sell_price)
    print("robust spread:", snap.spread_idr,
          f"({snap.spread_pct:.3f}%)" if snap.spread_pct else "")
    print("recommended:", snap.recommended_prices())
    print("my BUY-USDT ad:", w._find_my_ad_on_side(SIDE_BUY))
    print("my SELL-USDT ad:", w._find_my_ad_on_side(SIDE_SELL))
