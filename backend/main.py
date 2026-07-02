"""Check-Bybit — P2P monitoring + auto-reprice API (runs on VPS3).

Phase 1 (read-only):
  GET /api/health        — liveness, key status, repricer state
  GET /api/market        — best bid/ask, spread, my ad rank/price, velocity
  GET /api/orderbook     — raw top-of-book ladders (both sides)
  GET /api/pnl           — FIFO summary + annotated cycles
  GET /api/advice        — rule-based price recommendation
  GET /api/price-history — rolling price chart data

Phase 2 (auto-reprice):
  POST /api/auto-reprice  — {"enabled": true/false} toggle
"""
import json
import os
import threading
import time

from fastapi import FastAPI, Request
from fastapi.staticfiles import StaticFiles

from ad_repricer import AdRepricer
from advisor import (
    ROUND_TRIP_FEE_PCT, TREND_AGAINST_IDR_PER_MIN, WIDE_SPREAD_PCT, compute_advice,
)
from market_watcher import MarketWatcher
from order_watcher import OrderWatcher
from pnl_tracker import PnLTracker

POLL_PNL_SEC = 30.0
POLL_ORDER_SEC = 10.0
AUTO_REPRICE_INTERVAL_SEC = 15.0
STALE_MARKET_SEC = 30.0
PNL_STALE_SEC = 90.0

_ARMED_STATE_FILE = os.path.join(os.path.dirname(__file__), "armed_state.json")

app = FastAPI(title="Check-Bybit", version="0.2-phase2")

watcher = MarketWatcher()
pnl = PnLTracker(watcher._client)
order_watcher = OrderWatcher(watcher._client)
repricer = AdRepricer(watcher._client, cooldown_sec=90, max_delta_idr=150)
pnl_cache = {"summary": {}, "cycles": [], "updated_at": 0.0}
_started_at = time.time()


def _save_armed_state():
    try:
        with open(_ARMED_STATE_FILE, "w") as f:
            json.dump({"auto_reprice": repricer.enabled}, f)
    except Exception as e:
        print(f"[armed_state] save failed: {e}")


def _load_armed_state():
    try:
        with open(_ARMED_STATE_FILE) as f:
            st = json.load(f)
        repricer.enabled = bool(st.get("auto_reprice", False))
        print(f"[armed_state] restored: auto_reprice={repricer.enabled}")
    except FileNotFoundError:
        pass
    except Exception as e:
        print(f"[armed_state] load failed, using defaults: {e}")


def _pnl_loop():
    while True:
        try:
            pnl.poll()
            pnl_cache["summary"] = pnl.summary()
            pnl_cache["cycles"] = pnl.annotated_cycles()
            pnl_cache["updated_at"] = time.time()
        except Exception as e:
            print(f"[main] pnl poll error: {e}")
        time.sleep(POLL_PNL_SEC)


def _order_loop():
    while True:
        try:
            order_watcher.refresh()
        except Exception as e:
            print(f"[main] order poll error: {e}")
        time.sleep(POLL_ORDER_SEC)


def _auto_reprice_loop():
    """Every AUTO_REPRICE_INTERVAL_SEC: check advice, reprice if needed.

    Gates (all must pass):
    - repricer.enabled
    - market data fresh
    - pnl data fresh (need cost basis for breakeven floor)
    - no pending orders (buyer is currently paying)
    - my SELL ad exists (rank + ad_id known)
    - advised price differs from current by >= 1 IDR
    - advised state is actionable (not 'hold' / 'floor')
    """
    # States where auto-reprice fires (mirrors Binance Check logic)
    FIRE_STATES = {"rank", "aggressive", "rank_aggressive", "reprice"}

    while True:
        time.sleep(AUTO_REPRICE_INTERVAL_SEC)
        if not repricer.enabled:
            continue
        try:
            market_age = time.time() - watcher.latest.timestamp
            pnl_age = time.time() - pnl_cache.get("updated_at", 0)
            if market_age > STALE_MARKET_SEC:
                print(f"[auto_reprice] skip: market stale {market_age:.0f}s")
                continue
            if pnl_age > PNL_STALE_SEC:
                print(f"[auto_reprice] skip: pnl stale {pnl_age:.0f}s")
                continue
            if order_watcher.has_pending():
                print("[auto_reprice] skip: pending order active")
                continue

            inputs = _advice_inputs()
            my_ad = inputs.get("my_ad")
            if not my_ad or not my_ad.get("ad_id"):
                continue  # no active SELL ad yet

            result = compute_advice(lang="ru", **inputs)
            rec_price = result.get("recommended_price")
            state = result.get("state", "")

            if state not in FIRE_STATES or rec_price is None:
                continue

            current_price = my_ad["price"]

            # Breakeven floor: never sell below cost + fee
            summary = pnl_cache.get("summary") or {}
            max_cost = summary.get("open_tracked_max_cost_idr")
            if max_cost is not None:
                floor = max_cost * (1 + ROUND_TRIP_FEE_PCT / 100)
                if rec_price < floor:
                    print(f"[auto_reprice] BLOCKED: {rec_price:.0f} < floor {floor:.0f}")
                    continue

            ok, msg = repricer.reprice(my_ad["ad_id"], current_price, rec_price)
            print(f"[auto_reprice] state={state} ok={ok}: {msg}")
        except Exception as e:
            print(f"[auto_reprice] loop error: {e}")


@app.on_event("startup")
def _startup():
    _load_armed_state()
    watcher.start()
    threading.Thread(target=_pnl_loop, daemon=True).start()
    threading.Thread(target=_order_loop, daemon=True).start()
    threading.Thread(target=_auto_reprice_loop, daemon=True).start()


def _market_stale() -> bool:
    return (time.time() - watcher.latest.timestamp) > STALE_MARKET_SEC


@app.get("/api/health")
def health():
    return {
        "ok": True,
        "uptime_sec": round(time.time() - _started_at, 1),
        "signed_key_active": bool(watcher._client.api_key),
        "market_stale": _market_stale(),
        "last_market_ts": watcher.latest.timestamp,
        "pnl_updated_at": pnl_cache["updated_at"],
        "auto_reprice": repricer.enabled,
        "pending_orders": order_watcher.has_pending(),
        "last_reprice": repricer.last_result,
    }


@app.post("/api/auto-reprice")
async def set_auto_reprice(request: Request):
    body = await request.json()
    repricer.enabled = bool(body.get("enabled", False))
    _save_armed_state()
    return {"auto_reprice": repricer.enabled}


@app.get("/api/market")
def market():
    snap = watcher.latest
    return {
        "timestamp": snap.timestamp,
        "stale": _market_stale(),
        "best_buy_price": snap.best_buy_price,    # lowest ask (you pay to buy USDT)
        "best_sell_price": snap.best_sell_price,  # highest bid (you get selling USDT)
        "robust_buy_price": snap.robust_buy_price,
        "robust_sell_price": snap.robust_sell_price,
        "spread_idr": snap.spread_idr,
        "spread_pct": snap.spread_pct,
        "recommended_prices": snap.recommended_prices(),
        "my_buy_ad": watcher.my_buy_ad,     # our BUY-USDT ad (side=0), rank+price
        "my_sell_ad": watcher.my_sell_ad,   # our SELL-USDT ad (side=1)
        "my_ads_updated_at": watcher.my_ads_updated_at,
        "buy_velocity_idr_per_min": watcher.price_velocity_idr_per_min("buy"),
        "sell_velocity_idr_per_min": watcher.price_velocity_idr_per_min("sell"),
        "buy_trend_idr_per_min": watcher.price_trend_idr_per_min("buy"),
        "sell_trend_idr_per_min": watcher.price_trend_idr_per_min("sell"),
    }


@app.get("/api/price-history")
def price_history():
    """Rolling robust buy/sell price history for the dashboard chart. Same shape
    as Check's Binance endpoint. breakeven appears once we hold inventory (needs
    signed P&L, i.e. P2P perm) — None until then."""
    rows = list(watcher._price_history)
    summary = pnl_cache["summary"] or {}
    own_avg_cost = summary.get("open_tracked_avg_cost_idr")
    own_open_usdt = summary.get("open_tracked_usdt")
    has_position = own_open_usdt is not None and own_open_usdt > 1
    breakeven = (own_avg_cost * (1 + ROUND_TRIP_FEE_PCT / 100)
                 if has_position and own_avg_cost else None)
    return {
        "points": [{"t": r[0], "buy": r[1], "sell": r[2]} for r in rows],
        "breakeven": breakeven,
    }


@app.get("/api/orderbook")
def orderbook():
    snap = watcher.latest
    return {
        "timestamp": snap.timestamp,
        "asks": snap.buy_ads[:10],   # merchants selling USDT (you buy), cheapest first
        "bids": snap.sell_ads[:10],  # merchants buying USDT  (you sell), highest first
    }


@app.get("/api/pnl")
def pnl_endpoint():
    return {
        "summary": pnl_cache["summary"],
        "cycles": pnl_cache["cycles"],
        "updated_at": pnl_cache["updated_at"],
        "note": "empty until the Boba1 key has P2P permission" if not watcher._client.api_key else None,
    }


def _advice_inputs():
    """Assemble advisor signals from live snapshot + pnl. No manual override /
    debt-timer persistence in Phase 1 — active side is derived from inventory
    (holding USDT -> SELL mode, else BUY mode), same fallback rule Check uses."""
    now = time.time()
    summary = pnl_cache["summary"] or {}
    own_open_usdt = summary.get("open_tracked_usdt")
    holding = own_open_usdt is not None and own_open_usdt > 1

    if holding:
        active_side, my_ad, my_ad_changed_at = "SELL", watcher.my_sell_ad, watcher.my_sell_ad_changed_at
    else:
        active_side, my_ad, my_ad_changed_at = "BUY", watcher.my_buy_ad, watcher.my_buy_ad_changed_at

    my_ad_age_min = (now - my_ad_changed_at) / 60 if my_ad_changed_at else None
    cycles = pnl_cache["cycles"] or []
    minutes_since_fill = (now * 1000 - max(c["time"] for c in cycles)) / 60000 if cycles else None

    snap = watcher.latest
    rec = snap.recommended_prices()
    AGGRESSIVE_EXTRA_IDR = 5
    velocity_side = "buy" if active_side == "SELL" else "sell"

    own_avg_cost = summary.get("open_tracked_avg_cost_idr")
    sell_breakeven = (own_avg_cost * (1 + ROUND_TRIP_FEE_PCT / 100)
                      if holding and own_avg_cost else None)
    wide_spread = snap.spread_pct is not None and snap.spread_pct > WIDE_SPREAD_PCT

    if active_side == "SELL":
        rank1_price = rec.get("sell_usdt_at")
        rank5_price = snap.rank5_sell_price()
        rank5_profitable = rank5_price is not None and (sell_breakeven is None or rank5_price > sell_breakeven)
        baseline_price = rank5_price if (wide_spread and rank5_profitable) else rank1_price
        aggressive_price = (snap.robust_buy_price - AGGRESSIVE_EXTRA_IDR
                            if snap.robust_buy_price is not None else None)
    else:
        rank1_price = rec.get("buy_usdt_at")
        rank5_price = snap.rank5_buy_price()
        baseline_price = rank5_price if (wide_spread and rank5_price is not None) else rank1_price
        aggressive_price = (snap.robust_sell_price + AGGRESSIVE_EXTRA_IDR
                            if snap.robust_sell_price is not None else None)

    market_trend = watcher.price_trend_idr_per_min(velocity_side)
    market_speed = abs(market_trend) if market_trend is not None else None

    return {
        "active_side": active_side,
        "baseline_price": baseline_price,
        "aggressive_price": aggressive_price,
        "my_ad": my_ad,
        "my_ad_age_min": my_ad_age_min,
        "spread_pct": snap.spread_pct,
        # No signed order flow yet -> no debt timer in Phase 1; the debt branch
        # simply never fires (needs debt_age_min > threshold).
        "debt_amount": summary.get("open_sell_remainder_usdt", 0.0) if active_side == "SELL"
                       else summary.get("open_buy_surplus_usdt", 0.0),
        "debt_age_min": None,
        "minutes_since_fill": minutes_since_fill,
        "market_speed_idr_per_min": market_speed,
        "market_trend_idr_per_min": market_trend,
        "own_avg_cost_idr": summary.get("open_tracked_avg_cost_idr"),
        "own_max_cost_idr": summary.get("open_tracked_max_cost_idr"),
        "own_open_usdt": summary.get("open_tracked_usdt"),
    }


@app.get("/api/advice")
def advice(lang: str = "ru"):
    inputs = _advice_inputs()
    active_side = inputs["active_side"]
    market_trend = inputs["market_trend_idr_per_min"]
    result = compute_advice(lang=lang, **inputs)
    result["debt_age_min"] = inputs["debt_age_min"]
    result["my_ad_age_min"] = inputs["my_ad_age_min"]
    result["minutes_since_fill"] = inputs["minutes_since_fill"]
    result["market_speed_idr_per_min"] = inputs["market_speed_idr_per_min"]
    result["market_trend_idr_per_min"] = market_trend
    if market_trend is None:
        result["market_direction"] = "unknown"
        result["market_against"] = False
    elif active_side == "SELL":
        result["market_against"] = market_trend < -TREND_AGAINST_IDR_PER_MIN
        result["market_direction"] = "down" if market_trend < 0 else ("up" if market_trend > 0 else "flat")
    else:
        result["market_against"] = market_trend > TREND_AGAINST_IDR_PER_MIN
        result["market_direction"] = "up" if market_trend > 0 else ("down" if market_trend < 0 else "flat")
    result["data_stale"] = _market_stale()
    return result


# static dashboard (optional; Mac dashboard proxies these endpoints anyway)
try:
    app.mount("/", StaticFiles(directory="static", html=True), name="static")
except Exception:
    pass
