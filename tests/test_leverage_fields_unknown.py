"""A position_response without open_orders or leverage (missing or not a finite
number) leaves them unknown, never 0: the start gate then asks get_user_leverage instead
of refusing outright. The query confirms the requested leverage -> trading starts, no
change is sent; it reports another leverage or gives no answer -> no trading (the
examples exit with code 4). A complete message behaves as before.

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_leverage_fields_unknown.py
"""
import asyncio
from decimal import Decimal

from qfex2.cli_helpers import run_leverage_gate
from fake_exchange import SYM, run_all
from test_orphan_fix import make_strategy

WANT = 5
MISSING = object()


def make(pos, open_orders="0", lev="5", query=None):
    """query: the leverage get_user_leverage reports for SYM, MISSING (symbol not
    listed) or "timeout"."""
    s, c = make_strategy()
    c.positions.clear()
    getattr(c, "_position_seen", {}).clear()
    pr = {"symbol": SYM, "position": pos, "average_price": "4000", "open_orders": open_orders, "leverage": lev}
    pr = {k: v for k, v in pr.items() if v is not MISSING}
    c._update_position(pr)
    calls = {"set": 0, "query": 0}

    async def get_user_leverage():
        calls["query"] += 1
        if query == "timeout":
            raise asyncio.TimeoutError()
        return {} if query is MISSING else {SYM: None if query is None else Decimal(query)}

    async def set_user_leverage(symbol, leverage):
        calls["set"] += 1
        return {"ack": {}}
    c.get_user_leverage, c.set_user_leverage = get_user_leverage, set_user_leverage
    return s, c, calls


async def gate(s, c):
    return await run_leverage_gate(c, SYM, WANT, s.trading_enabled, connect_timeout_s=0.2)


async def test_open_position_without_leverage_asks_the_query():
    for pos in ("0.01", "-0.01"):
        for lev in (MISSING, None, "NaN", "abc"):
            s, c, calls = make(pos, lev=lev, query="5")
            assert await gate(s, c) is True and s.trading_enabled.is_set(), (pos, lev)
            assert calls == {"set": 0, "query": 1}, (pos, lev, calls)        # never a change with a position
            for other in ("3", None, MISSING, "timeout"):                     # not confirmed: no trading
                s, c, calls = make(pos, lev=lev, query=other)
                assert await gate(s, c) is False and not s.trading_enabled.is_set(), (pos, lev, other)
                assert calls["set"] == 0, (pos, lev, other, calls)


async def test_flat_without_open_orders_asks_the_query():
    for oo in (MISSING, None, "NaN", ""):
        s, c, calls = make("0", open_orders=oo, lev="5")                     # the message reports 5 already
        assert await gate(s, c) is True and calls == {"set": 0, "query": 0}, (oo, calls)
        s, c, calls = make("0", open_orders=oo, lev="3", query="5")          # message says 3, the query 5
        assert await gate(s, c) is True and s.trading_enabled.is_set(), oo
        assert calls == {"set": 0, "query": 1}, (oo, calls)
        for other in ("3", "timeout", MISSING):                              # orders may rest: no change sent
            s, c, calls = make("0", open_orders=oo, lev="3", query=other)
            assert await gate(s, c) is False and not s.trading_enabled.is_set(), (oo, other)
            assert calls["set"] == 0, (oo, other, calls)


async def test_complete_message_as_before():
    s, c, calls = make("0.01", lev="5")                                       # reported: no query needed
    assert await gate(s, c) is True and calls == {"set": 0, "query": 0}, calls
    s, c, calls = make("0.01", lev="3", query="5")                            # reported other leverage: refused
    assert await gate(s, c) is False and calls == {"set": 0, "query": 0}, calls
    s, c, calls = make("0", lev="5", query="5")                               # flat, query confirms
    assert await gate(s, c) is True and calls == {"set": 0, "query": 1}, calls


if __name__ == "__main__":
    run_all(globals())
