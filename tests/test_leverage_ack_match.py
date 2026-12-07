"""A set_user_leverage ack (or err) resolves the pending call only if its symbol and
leverage match that call; any other ack/err is logged and ignored.

Run from the repo root:  PYTHONPATH=src:tests python tests/test_leverage_ack_match.py
"""
import asyncio
import dataclasses
import json

from fake_exchange import SYM, run_all, set_position, settle
from test_orphan_fix import make_strategy

STATES = ("flat", "long", "short", "order_open", "unknown")
WRONG = [{"symbol": "SILVER-USD", "leverage": 5}, {"symbol": SYM, "leverage": 3},
         {"symbol": SYM}, {"leverage": 5}, {}, {"symbol": SYM, "leverage": 5.5},
         {"symbol": SYM, "leverage": "abc"}, None]


def make(state):
    s, c = make_strategy()
    if state == "unknown":
        c.positions.clear()
    else:
        set_position(c, {"flat": "0", "long": "0.01", "short": "-0.01", "order_open": "0"}[state])
    c.cfg = dataclasses.replace(c.cfg, order_update_timeout_s=0.3)
    async def enqueue(msg):
        pass
    c._enqueue_trade = enqueue
    return c


def ack(params):
    inc = {"type": "set_user_leverage"}
    if params is not None:
        inc["params"] = params
    return json.dumps({"ack": {"incoming_message": inc}})


def err(params):
    inc = {"type": "set_user_leverage"}
    if params is not None:
        inc["params"] = params
    return json.dumps({"err": {"error_code": "X", "incoming_message": inc}})


async def run(c, raw_msgs):
    task = asyncio.create_task(type(c).set_user_leverage(c, SYM, 5))
    await settle()
    for raw in raw_msgs:
        await c._handle_trade_message(raw)
    try:
        return await task
    except asyncio.TimeoutError:
        return "timeout"
    except Exception as e:
        return type(e).__name__


async def test_mismatching_ack_or_err_ignored():
    for state in STATES:
        for params in WRONG:
            for make_msg in (ack, err):
                c = make(state)
                assert await run(c, [make_msg(params)]) == "timeout", (state, params, make_msg.__name__)


async def test_matching_ack_and_err_resolve():
    for state in STATES:
        c = make(state)
        r = await run(c, [ack({"symbol": "SILVER-USD", "leverage": 5}), ack({"symbol": SYM, "leverage": 5})])
        assert isinstance(r, dict) and "ack" in r, (state, r)
        c = make(state)
        assert await run(c, [err({"symbol": SYM, "leverage": 5})]) == "QFEXTradeError", state


if __name__ == "__main__":
    run_all(globals())
