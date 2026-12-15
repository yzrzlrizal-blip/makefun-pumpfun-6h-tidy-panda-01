"""Momentum rotation bot for the pump.fun 6H paper-trading sprint.

The hello message fixes the caps; every batch then carries one slot of
events, marks and fills, and this bot answers with its orders for that slot.

Idea: most new coins die within minutes, and the ones that run do most of
it early, while their real reserves are still only a few SOL. So scalp
that first leg: wait for first proof of demand (real reserves of a few
SOL, a handful of distinct buyers, buy volume ahead of sell volume,
price above its create price and still near its peak with fresh inflow),
buy up to the per-order cap, then leave quickly -- a short time stop of
about two minutes, a disaster stop, and a far take-profit for the rare
coin that explodes inside the window. Holding longer mostly gives the
move back. Each coin is traded at most once, so the five position slots
keep rotating across many distinct coins.
"""

import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

SOL = makefun_bot.LAMPORTS_PER_SOL

# Entry filters.
MIN_AGE_SLOTS = 25
MAX_AGE_SLOTS = 3600            # about 24 minutes at 2.5 slots per second
MIN_REAL_QUOTE = 2 * SOL        # first proof of demand; cap then allows 0.02
MAX_REAL_QUOTE = 5 * SOL        # the early leg is over once reserves grow
MIN_TRADES = 10
MIN_BUYERS = 5
MIN_BUY_SHARE = 0.60            # buy volume / (buy + sell volume), lifetime
MIN_PRICE_RISE = 1.10           # versus the create price
MAX_OFF_PEAK = 0.88             # price still within 12% of its peak
RECENT_SLOTS = 300              # momentum lookback, about 2 minutes
MIN_RECENT_GROWTH = 1.05        # real reserves growth over the lookback
MIN_BUY = SOL // 50             # 0.02 SOL, safely over the 0.01 round-trip bar
MAX_BUY = SOL // 20             # 0.05 SOL ceiling per coin

# Exit rules, as fractions of entry cost.
STOP_LOSS = 0.80                # disaster stop at -20%
TAKE_PROFIT = 2.50              # bank the rare explosion at +150%
TRAIL_ARM = 1.30                # trailing stop arms at +30%
TRAIL_GIVEBACK = 0.85           # then sell 15% below the best price seen
MAX_HOLD_SLOTS = 300            # about 2 minutes, then rotate the slot
QUIET_SLOTS = 100000            # the time stop already covers inactivity
SELL_SLIPPAGE_BPS = 2500
BUY_SLIPPAGE_BPS = 1500

# Guardrail pace: the final window is 6 hours (about 54,000 slots) and a
# qualifying entry needs round trips on at least 20 coins. The strict
# filters alone may not trade that often in a quiet window, so when the
# entry pace falls behind, a looser filler tier trades minimum size on
# merely plausible coins. It never fires while the strict tier is ahead.
WINDOW_SLOTS = 54000
TARGET_COINS = 24
FILLER_MAX_REAL_QUOTE = 15 * SOL
FILLER_MIN_TRADES = 8
FILLER_MIN_BUYERS = 4
FILLER_MIN_BUY_SHARE = 0.50
FILLER_MAX_OFF_PEAK = 0.75
FILLER_MIN_GROWTH = 0.98
FILLER_BUY = SOL // 50          # 0.02 SOL, the strict tier's minimum


class Coin:
    """Running statistics for one mint, updated from the event stream."""

    __slots__ = (
        "created_slot", "create_price", "peak_price", "trades", "buyers",
        "buy_volume", "sell_volume", "last_trade_slot", "history",
        "entered_slot", "entry_price", "best_price", "done",
    )

    def __init__(self, slot, price):
        self.created_slot = slot
        self.create_price = price
        self.peak_price = price
        self.trades = 0
        self.buyers = set()
        self.buy_volume = 0
        self.sell_volume = 0
        self.last_trade_slot = slot
        self.history = deque()  # (slot, real_quote_reserves), sparse samples
        self.entered_slot = None
        self.entry_price = None
        self.best_price = None
        self.done = False


coins = {}
start_slot = None
entered_count = 0


def price_of(curve):
    if curve is None or curve.virtual_token_reserves <= 0:
        return None
    return curve.virtual_quote_reserves / curve.virtual_token_reserves


def observe(state, batch):
    """Fold this batch's events into the per-coin statistics."""
    slot = batch["slot"]
    for event in batch["events"]:
        mint = event["mint"]
        curve = state.curves.get(mint)
        price = price_of(curve)
        coin = coins.get(mint)
        if coin is None:
            if price is None:
                continue
            coin = Coin(event.get("slot", slot), price)
            coins[mint] = coin
        if price is not None and price > coin.peak_price:
            coin.peak_price = price
        if event["event"] != "TradeEvent":
            continue
        coin.trades += 1
        coin.last_trade_slot = slot
        amount = int(event.get("quote_amount") or event.get("sol_amount") or 0)
        if event.get("is_buy"):
            coin.buy_volume += amount
            user = event.get("user")
            if user:
                coin.buyers.add(user)
        else:
            coin.sell_volume += amount
        if curve is not None:
            if not coin.history or slot - coin.history[-1][0] >= 25:
                coin.history.append((slot, curve.real_quote_reserves))
            while coin.history and slot - coin.history[0][0] > RECENT_SLOTS + 50:
                coin.history.popleft()


def recent_growth(coin, slot, real_quote):
    """Real-reserve growth versus the oldest sample inside the lookback."""
    for sample_slot, sample_real in coin.history:
        if slot - sample_slot <= RECENT_SLOTS:
            if sample_real <= 0:
                return 0.0
            return real_quote / sample_real
    return 0.0


def entry_candidate(state, mint, slot, filler=False):
    """Return the buy size in lamports when a coin passes every filter.

    With filler=True the looser guardrail-pace tier applies instead and
    the size is the fixed minimum.
    """
    coin = coins.get(mint)
    curve = state.curves.get(mint)
    if coin is None or curve is None or curve.complete or coin.done:
        return 0
    if coin.entered_slot is not None or mint in state.positions:
        return 0
    age = slot - coin.created_slot
    if age < MIN_AGE_SLOTS or age > MAX_AGE_SLOTS:
        return 0
    real = curve.real_quote_reserves
    max_real = FILLER_MAX_REAL_QUOTE if filler else MAX_REAL_QUOTE
    if real < MIN_REAL_QUOTE or real > max_real:
        return 0
    min_trades = FILLER_MIN_TRADES if filler else MIN_TRADES
    min_buyers = FILLER_MIN_BUYERS if filler else MIN_BUYERS
    if coin.trades < min_trades or len(coin.buyers) < min_buyers:
        return 0
    total = coin.buy_volume + coin.sell_volume
    min_share = FILLER_MIN_BUY_SHARE if filler else MIN_BUY_SHARE
    if total <= 0 or coin.buy_volume / total < min_share:
        return 0
    price = price_of(curve)
    if price is None or coin.create_price <= 0:
        return 0
    if not filler and price < coin.create_price * MIN_PRICE_RISE:
        return 0
    max_off_peak = FILLER_MAX_OFF_PEAK if filler else MAX_OFF_PEAK
    if price < coin.peak_price * max_off_peak:
        return 0
    min_growth = FILLER_MIN_GROWTH if filler else MIN_RECENT_GROWTH
    if recent_growth(coin, slot, real) < min_growth:
        return 0
    cap = state.max_buy_lamports(mint)
    size = min(cap, FILLER_BUY if filler else MAX_BUY)
    if size < MIN_BUY:
        return 0
    return size


def behind_pace(slot):
    """True when entries so far lag the 20-coin guardrail pace."""
    if start_slot is None or entered_count >= TARGET_COINS:
        return False
    elapsed = slot - start_slot
    if elapsed < WINDOW_SLOTS // 12:
        return False
    pace = TARGET_COINS * min(elapsed, WINDOW_SLOTS) / WINDOW_SLOTS
    return entered_count < pace - 1


def exit_reason(state, mint, slot):
    """Why an open position should be sold on this slot, or None to hold."""
    coin = coins.get(mint)
    curve = state.curves.get(mint)
    holding = state.positions.get(mint)
    if coin is None or curve is None or holding is None or curve.complete:
        return None
    if any(p.order["side"] == "sell" and p.order["mint"] == mint
           for p in state.pending.values()):
        return None
    price = price_of(curve)
    if price is None or holding.token_amount <= 0:
        return None
    cost_price = holding.cost_lamports / holding.token_amount
    if cost_price <= 0:
        return None
    ratio = price / cost_price
    if coin.best_price is None or price > coin.best_price:
        coin.best_price = price
    if ratio <= STOP_LOSS:
        return "stop"
    if ratio >= TAKE_PROFIT:
        return "take-profit"
    if (coin.best_price >= cost_price * TRAIL_ARM
            and price <= coin.best_price * TRAIL_GIVEBACK):
        return "trailing"
    entered = coin.entered_slot if coin.entered_slot is not None else slot
    if slot - entered >= MAX_HOLD_SLOTS:
        return "time"
    if slot - coin.last_trade_slot >= QUIET_SLOTS and slot - entered >= 300:
        return "quiet"
    return None


def on_batch(state, batch):
    """Decide this slot's orders: exits first, then fresh entries."""
    global start_slot, entered_count
    slot = batch["slot"]
    if start_slot is None:
        start_slot = slot
    observe(state, batch)
    caps = state.hello["caps"]
    tx = state.tx_fee_lamports()
    orders = []

    # Exits free position slots, so they go first.
    for mint in list(state.positions):
        if len(orders) >= caps["max_orders_per_batch"]:
            break
        if exit_reason(state, mint, slot) is None:
            continue
        orders.append({
            "side": "sell",
            "mint": mint,
            "token_amount": state.positions[mint].token_amount,
            "max_slippage_bps": SELL_SLIPPAGE_BPS,
        })
        coins[mint].done = True

    # Entries: strongest recent inflow first, one buy per coin ever.
    free_slots = caps["max_open_positions"] - state.committed_position_count()
    free_cash = state.free_cash_lamports()
    if free_slots > 0:
        filler = behind_pace(slot)
        scored = []
        for mint in coins:
            size = entry_candidate(state, mint, slot)
            if not size and filler:
                size = entry_candidate(state, mint, slot, filler=True)
            if size:
                curve = state.curves[mint]
                scored.append((recent_growth(coins[mint], slot,
                                              curve.real_quote_reserves),
                               mint, size))
        scored.sort(reverse=True)
        for _growth, mint, size in scored:
            if free_slots <= 0 or len(orders) >= caps["max_orders_per_batch"]:
                break
            if free_cash < size + tx:
                continue
            orders.append({
                "side": "buy",
                "mint": mint,
                "quote_lamports": size,
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            coin = coins[mint]
            coin.entered_slot = slot
            entered_count += 1
            coin.entry_price = price_of(state.curves[mint])
            coin.best_price = coin.entry_price
            free_cash -= size + tx
            free_slots -= 1
    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
