"""The per-order fill state is bounded by time and count like _TimeBoundedSet, without
reopening the fill dedupe: 100,000 finished orders never exceed the bound, an open (resting) order is
never evicted by that churn, and a replay of a recent order still counts nothing.
Same bound for the other stores of this shape (pattern hits): terminal statuses of
placements that never got an answer, and the store of quotes filled before the ACK.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_bounded_order_state.py
"""
import asyncio
import dataclasses
from decimal import Decimal

import qfex2.base_client as bc
from fake_exchange import SYM, quiet, run_all, set_position, settle
from test_orphan_fix import make_strategy
from qfex2.base_client import QFEXTradeError
from qfex2.models import Side

N = 100_000
BOUND = getattr(bc, "_MAX_ORDER_STATE_MEMORY", 10_000)


def make(state="flat"):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    fills = []
    async def on_fill(f):
        fills.append((f["order_id"], f["filled_qty_delta"]))
    s.on_fill = on_fill
    return s, c, fills


def resp(oid, rem, status, trade_id=None):
    return {"order_id": oid, "client_order_id": None, "symbol": SYM, "type": "ALO", "side": "BUY",
            "status": status, "quantity": "1", "quantity_remaining": rem, "price": "4000",
            "trade_id": trade_id}


def stored(c):
    return len(c._order_last_remaining) + len(getattr(c, "_finished_order_remaining", ()))


async def churn(c, n):
    worst = 0
    for i in range(n):
        await c._handle_order_response(resp(f"F{i}", "1", "ACK"))
        await c._handle_order_response(resp(f"F{i}", "0", "FILLED", f"T{i}"))
        if i % 500 == 0:
            worst = max(worst, stored(c), len(c._seen_trades._data))
    return max(worst, stored(c), len(c._seen_trades._data))


async def test_100k_finished_orders_stay_bounded_and_open_order_kept():
    s, c, fills = make()
    await c._handle_order_response(resp("OPEN", "1", "ACK"))
    await c._handle_order_response(resp("OPEN", "0.5", "FILLED", "T-open-1"))  # partially filled, resting
    worst = await churn(c, N)
    assert worst <= BOUND + 1, worst                                           # + the one open order
    fills.clear()
    await c._handle_order_response(resp("OPEN", "0.2", "ACK", "T-open-2"))
    assert fills == [("OPEN", Decimal("0.3"))], fills                          # not 0.8: never evicted
    # the fill dedupe still holds for a recent finished order: replays count nothing
    last = f"F{N - 1}"
    for m in (resp(last, "0", "FILLED", f"T{N - 1}"), resp(last, "1", "ACK"), resp(last, "0.5", "ACK", "T-x")):
        await c._handle_order_response(m)
    assert fills == [("OPEN", Decimal("0.3"))], fills


async def test_open_order_survives_churn_in_every_state():
    for state in ("flat", "long", "short", "order_open", "unknown"):
        s, c, fills = make(state)
        await c._handle_order_response(resp("OPEN", "1", "ACK"))
        await c._handle_order_response(resp("OPEN", "0.5", "ACK", "T1"))
        await churn(c, BOUND + 500)
        fills.clear()
        await c._handle_order_response(resp("OPEN", "0.2", "ACK", "T2"))
        assert fills == [("OPEN", Decimal("0.3"))], (state, fills)


async def test_unanswered_placements_bounded():
    s, c, fills = make()
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=0)
    async def enqueue(msg):
        pass
    c._enqueue_trade = enqueue
    for i in range(BOUND + 2_000):
        try:
            await c.send_gtc_alo(SYM, Side.BUY, Decimal("0.01"), Decimal("4000"))
        except asyncio.TimeoutError:
            pass
    assert len(c._client_oid_terminal_statuses) <= BOUND, len(c._client_oid_terminal_statuses)


async def test_quote_filled_store_emptied_on_every_exit_path():
    for outcome in ("timeout", "reject"):
        s, c, _ = make()
        quiet(s)
        async def send_gtc_alo(symbol, side, quantity, price, client_order_id=None):
            orsp = {"order_id": "Q", "client_order_id": client_order_id, "symbol": SYM, "side": "BUY",
                    "status": "FILLED", "type": "ALO", "price": "3999", "quantity": "0.01",
                    "quantity_remaining": "0"}
            s._note_quote_fill({"order_response": orsp, "filled_qty_delta": Decimal("0.01"),
                                "symbol": SYM, "client_order_id": client_order_id, "order_id": "Q"})
            if outcome == "timeout":
                raise asyncio.TimeoutError()
            raise QFEXTradeError({"error_code": "X"})
        c.send_gtc_alo = send_gtc_alo
        await s._place_quote(Side.BUY, Decimal("3999"), "bid_order_id", "bid_price")
        assert not s._filled_pending_quote_coids and not s._pending_quote_coids, outcome


if __name__ == "__main__":
    run_all(globals())
