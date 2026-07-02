"""Pulls completed Bybit P2P orders via the signed endpoint
POST /v5/p2p/order/simplifyList and keeps a running FIFO ledger.

The FIFO engine below (_fifo_match / _fifo_annotate / _drain_lots / summary) is
exchange-agnostic and copied verbatim from the Binance Check tracker. Only the
I/O in poll() is Bybit-specific. Requires the P2P key permission — until that is
on, poll() is a no-op (client has no key) and the ledger stays empty.

RE-VERIFY the order field names + the fee field against a real payload once the
key has P2P permission (marked in poll()); they are mapped defensively here.
Runs on VPS3 only (the Mac can't reach Bybit).
"""
import time

SESSION_GAP_HOURS = 3  # a quiet gap this long marks the start of a new trading session

# Bybit P2P order "side": 0 = order against our BUY ad (we bought USDT),
# 1 = against our SELL ad (we sold USDT). Mapped to the FIFO engine's BUY/SELL.
_SIDE_MAP = {0: "BUY", 1: "SELL", "0": "BUY", "1": "SELL"}


class PnLTracker:
    def __init__(self, client):
        """client: a BybitP2PClient (may be key-less; poll() then no-ops)."""
        self.client = client
        self.seen_order_numbers = set()
        self.cycles = []  # list of {time, side, asset, fiat, amount, unit_price, total}
        # Manual USDT transfers OUT of the trading balance (withdrawals / moves to
        # another wallet). These are NOT trades - no IDR changes hands, no P&L is
        # realized - but they DO remove inventory, so FIFO must consume the oldest
        # open buy lots or the tracked open position drifts above the real balance.
        # Each: {time, side:"WITHDRAW", amount}. Loaded from an external file on the
        # VPS (Binance's trade history has no record of an internal transfer).
        self.withdrawals = []

    def add_withdrawal(self, usdt: float, time_ms: int = None, note: str = ""):
        self.withdrawals.append({
            "time": int(time_ms) if time_ms is not None else int(time.time() * 1000),
            "side": "WITHDRAW",
            "asset": "USDT",
            "amount": float(usdt),
            "note": note,
        })

    def _events(self):
        """Trades and withdrawals merged into one time-ordered event stream -
        the single source the FIFO walks so a withdrawal removes the oldest
        still-open lots exactly like a sell would (minus the P&L)."""
        merged = list(self.cycles) + list(self.withdrawals)
        merged.sort(key=lambda t: t["time"])
        return merged

    # Bybit P2P order status: 50 = completed/finished. RE-VERIFY live.
    _COMPLETED_STATUS = {50, "50"}

    def poll(self, max_pages: int = 4, size: int = 30):  # Bybit P2P max page size = 30
        """Fetch recent completed P2P orders, return list of newly seen ones.
        No-op (returns []) when the client has no key — Phase 1 before P2P perm.

        Field names below are mapped defensively from the Bybit docs and MUST be
        RE-VERIFIED against a real order/simplifyList payload once the key has
        P2P permission (this is the pnl half of the handoff's 'capture the signed
        shape' task)."""
        if not getattr(self.client, "api_key", ""):
            return []
        new_trades = []
        for page in range(1, max_pages + 1):
            resp = self.client.completed_orders(page=page, size=size)
            rc = resp.get("ret_code") if "ret_code" in resp else resp.get("retCode")
            if rc not in (0, None):
                print(f"[pnl_tracker] simplifyList ret_code={rc} {resp.get('ret_msg') or resp.get('retMsg')}")
                break
            result = resp.get("result") or {}
            orders = result.get("items") or result.get("list") or []
            if not orders:
                break
            for order in orders:
                order_no = str(order.get("id") or order.get("orderId") or order.get("orderNo"))
                status = order.get("status")
                if status not in self._COMPLETED_STATUS or order_no in self.seen_order_numbers:
                    continue
                self.seen_order_numbers.add(order_no)
                amount = float(order.get("notifyTokenQuantity") or 0)   # USDT qty
                unit_price = float(order.get("price") or 0)
                total = float(order.get("amount") or amount * unit_price)  # IDR total
                trade = {
                    "order_number": order_no,
                    "time": int(order.get("createDate") or order.get("createTime") or 0),
                    "side": _SIDE_MAP.get(order.get("side"), "BUY"),
                    "asset": order.get("tokenId", "USDT"),
                    "fiat": order.get("currencyId", "IDR"),
                    "amount": amount,       # USDT
                    "unit_price": unit_price,  # IDR per USDT
                    "total": total,         # IDR
                    # Bybit P2P fee — expected ~0, but read live rather than assumed.
                    # (Denominated in the crypto asset like Binance's, if present.)
                    "commission": float(order.get("fee", 0) or 0),
                }
                self.cycles.append(trade)
                new_trades.append(trade)
            if len(orders) < size:
                break
        self.cycles.sort(key=lambda t: t["time"])
        return new_trades

    @staticmethod
    def _fee_per_unit_idr(c):
        """Commission for one trade, spread evenly across its units and
        converted to IDR at that trade's own price - the only sane way to
        blend a USDT-denominated fee into an IDR FIFO ledger."""
        return (c.get("commission", 0.0) / c["amount"]) * c["unit_price"] if c["amount"] > 1e-9 else 0.0

    @staticmethod
    def _drain_lots(buy_queue, amount):
        """Remove `amount` of USDT inventory from the front of the FIFO buy
        queue (oldest lots first), no proceeds and no P&L - a withdrawal
        consumes lots exactly like a sell, minus the money. Works on both the
        match and annotate queues (only touches lot["amount"]). Amount beyond
        the tracked queue was untracked balance and is simply dropped."""
        remaining = amount
        while remaining > 1e-9 and buy_queue:
            lot = buy_queue[0]
            take = min(remaining, lot["amount"])
            lot["amount"] -= take
            remaining -= take
            if lot["amount"] <= 1e-9:
                buy_queue.pop(0)

    @staticmethod
    def _fifo_match(events):
        """events: trades sorted by time. True time-respecting FIFO - a SELL can
        only consume BUY lots that happened at or before it, never a later one
        (you can't fund a sale with USDT you haven't bought yet). Any sell amount
        left over once the queue runs dry was funded by untracked/pre-existing
        balance - no known cost basis, excluded from realized P&L rather than
        wrongly matched against a future buy's price.

        realized_pnl is net of both legs' Binance commission (see poll()) -
        a price-only FIFO match looks profitable far more often than it
        actually is once that's counted in."""
        buy_queue = []
        realized_pnl = 0.0
        matched_cycles = 0
        unmatched_sell_usdt = 0.0
        for c in events:
            if c["side"] == "BUY":
                buy_queue.append({
                    "amount": c["amount"], "unit_price": c["unit_price"],
                    "fee_per_unit_idr": PnLTracker._fee_per_unit_idr(c),
                })
            elif c["side"] == "WITHDRAW":
                # Removes inventory but is not a sale: no realized P&L, no matched cycle.
                PnLTracker._drain_lots(buy_queue, c["amount"])
            else:
                remaining = c["amount"]
                sell_unit = c["unit_price"]
                sell_fee_per_unit = PnLTracker._fee_per_unit_idr(c)
                while remaining > 1e-9 and buy_queue:
                    lot = buy_queue[0]
                    take = min(remaining, lot["amount"])
                    gross = take * (sell_unit - lot["unit_price"])
                    fees = take * (lot["fee_per_unit_idr"] + sell_fee_per_unit)
                    realized_pnl += gross - fees
                    lot["amount"] -= take
                    remaining -= take
                    if lot["amount"] <= 1e-9:
                        buy_queue.pop(0)
                        matched_cycles += 1
                if remaining > 1e-9:
                    unmatched_sell_usdt += remaining
        return realized_pnl, matched_cycles, unmatched_sell_usdt, buy_queue

    @staticmethod
    def _fifo_annotate(events):
        """Same time-respecting FIFO as _fifo_match, but tags each trade with
        the profit_idr it actually realized instead of only a running total -
        lets the ledger table show real per-row profit. BUY rows get
        profit_idr=None (nothing realized until a later sell closes them) and
        open_usdt = however much of that lot is still unsold once every event
        has been processed (0 once it's fully matched away). open_usdt carries
        no price - the caller knows the live market price, this module doesn't.
        A SELL that outruns the buy queue gets unmatched_usdt>0 on top of the
        profit from whatever portion did match."""
        buy_queue = []  # [{"row": dict, "amount": float, "unit_price": float, "fee_per_unit_idr": float}, ...]
        annotated = []
        for c in events:
            row = dict(c)
            if c["side"] == "BUY":
                buy_queue.append({
                    "row": row, "amount": c["amount"], "unit_price": c["unit_price"],
                    "fee_per_unit_idr": PnLTracker._fee_per_unit_idr(c),
                })
                row["profit_idr"] = None
                row["unmatched_usdt"] = 0.0
                row["open_usdt"] = 0.0
            elif c["side"] == "WITHDRAW":
                PnLTracker._drain_lots(buy_queue, c["amount"])
                row["profit_idr"] = None
                row["unmatched_usdt"] = 0.0
                row["open_usdt"] = 0.0
            else:
                remaining = c["amount"]
                sell_unit = c["unit_price"]
                sell_fee_per_unit = PnLTracker._fee_per_unit_idr(c)
                profit = 0.0
                while remaining > 1e-9 and buy_queue:
                    lot = buy_queue[0]
                    take = min(remaining, lot["amount"])
                    gross = take * (sell_unit - lot["unit_price"])
                    fees = take * (lot["fee_per_unit_idr"] + sell_fee_per_unit)
                    profit += gross - fees
                    lot["amount"] -= take
                    remaining -= take
                    if lot["amount"] <= 1e-9:
                        buy_queue.pop(0)
                # profit_idr is net of both legs' commission (see poll()/_fee_per_unit_idr) -
                # the dashboard ledger shows real take-home, not a price-only mirage.
                row["profit_idr"] = round(profit, 2)
                row["unmatched_usdt"] = round(remaining, 4) if remaining > 1e-9 else 0.0
            annotated.append(row)
        for lot in buy_queue:
            lot["row"]["open_usdt"] = round(lot["amount"], 4)
        return annotated

    def annotated_cycles(self):
        """self.cycles (raw trades) with per-row profit_idr filled in - what
        the dashboard ledger table renders instead of bare totals."""
        return self._fifo_annotate(self._events())

    @staticmethod
    def _open_position(lots):
        usdt = sum(l["amount"] for l in lots)
        cost_idr = sum(l["amount"] * l["unit_price"] for l in lots)
        avg_cost = round(cost_idr / usdt, 2) if usdt > 1e-9 else None
        return round(usdt, 4), avg_cost

    def summary(self):
        events = self._events()
        realized_pnl, matched_cycles, unmatched_sell_usdt, open_lots = self._fifo_match(events)
        open_tracked_usdt, open_tracked_avg_cost = self._open_position(open_lots)

        buys = [c for c in self.cycles if c["side"] == "BUY"]
        sells = [c for c in self.cycles if c["side"] == "SELL"]
        total_buy_amount = sum(c["amount"] for c in buys)
        total_sell_amount = sum(c["amount"] for c in sells)
        # Simple net flow (not FIFO-causal) - the right number for "current state"
        # questions like "do I owe a rebuy right now", since it's just conservation
        # of USDT and doesn't care which specific lot funded which sale.
        # Positive => sold more than bought back yet (open "need to rebuy" gap).
        # Negative => bought more than sold (holding spare USDT, free to sell).
        net = round(total_sell_amount - total_buy_amount, 4)

        # Current trading session = trades after the most recent gap > SESSION_GAP_HOURS.
        session_events = events
        for i in range(len(events) - 1, 0, -1):
            gap_h = (events[i]["time"] - events[i - 1]["time"]) / 3_600_000
            if gap_h > SESSION_GAP_HOURS:
                session_events = events[i:]
                break
        session_pnl, session_matched, _, session_open_lots = self._fifo_match(session_events)
        session_open_usdt, session_open_avg_cost = self._open_position(session_open_lots)

        open_tracked_max_cost_idr = (
            max(l["unit_price"] for l in open_lots) if open_lots else None
        )
        return {
            "total_trades": len(self.cycles),
            "buy_trades": len(buys),
            "sell_trades": len(sells),
            "matched_cycles": matched_cycles,
            "realized_pnl_idr": round(realized_pnl, 2),
            "unmatched_sell_usdt": round(unmatched_sell_usdt, 4),
            "open_tracked_usdt": open_tracked_usdt,
            "open_tracked_avg_cost_idr": open_tracked_avg_cost,
            "open_tracked_max_cost_idr": open_tracked_max_cost_idr,
            "open_sell_remainder_usdt": max(0.0, net),
            "open_buy_surplus_usdt": max(0.0, -net),
            "session_start_ms": session_events[0]["time"] if session_events else None,
            "session_matched_cycles": session_matched,
            "session_realized_pnl_idr": round(session_pnl, 2),
            "session_open_usdt": session_open_usdt,
            "session_open_avg_cost_idr": session_open_avg_cost,
        }


if __name__ == "__main__":
    from bybit_client import client_from_env

    tracker = PnLTracker(client_from_env())
    new = tracker.poll()
    print(f"New completed orders this poll: {len(new)} (0 is expected before P2P perm)")
    print("Summary:", tracker.summary())
