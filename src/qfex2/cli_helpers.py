"""
Shared helpers for qfex2 runnable scripts. This module exists
so credential-resolution and leverage-gate control flow live in one
place rather than drifting independently across near-identical copies
in separate scripts (this already happened once, when QFEXTradeError
handling on set_user_leverage was added to one script but not others
that existed at the time).

Deliberately NOT shared: shutdown/cleanup. A maker-style script has
resting orders to cancel before stopping; a taker-style script (IOC/
MARKET orders never rest) can just call client.stop() directly — forcing
both into one function would mean every caller describing its orders in
a shape general enough to cover both cases, more ceremony than a small,
obvious call site per script.
"""

from __future__ import annotations

import argparse
import asyncio
import os
from decimal import Decimal, InvalidOperation
from typing import Optional, Tuple

from .base_client import QFEXTradeError, _QFEXBaseClient


def decimal_arg(text: str) -> Decimal:
    """argparse type for a decimal argument: a finite number, else the normal
    argparse error — plain type=Decimal raised a traceback instead."""
    try:
        d = Decimal(text)
    except (InvalidOperation, ValueError, TypeError):
        d = None
    if d is None or not d.is_finite():
        raise argparse.ArgumentTypeError(f"not a finite decimal number: {text!r}")
    return d


def optional_decimal_arg(text: str) -> Optional[Decimal]:
    """Like decimal_arg, but 'none' (any case) means None: the feature is off."""
    if text.strip().lower() == "none":
        return None
    return decimal_arg(text)


def resolve_credentials(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> Tuple[str, str]:
    """
    Resolves (public_key, secret_key) from --public-key/--secret-key,
    falling back to the QFEX_PUBLIC_KEY/QFEX_SECRET_KEY environment
    variables. Env vars are the default path to keep credentials out of
    shell history and process listings (`ps` shows CLI args to any user
    on a shared box); the CLI flags stay available for quick overrides.

    Calls parser.error(...) (prints usage, raises SystemExit) if either
    credential is missing from both sources — same as any other argparse
    validation failure, so callers don't need to separately handle a
    missing-credentials case.
    """
    public_key = args.public_key or os.environ.get("QFEX_PUBLIC_KEY")
    secret_key = args.secret_key or os.environ.get("QFEX_SECRET_KEY")
    if not public_key or not secret_key:
        missing = [
            name
            for name, val in (
                ("--public-key / QFEX_PUBLIC_KEY", public_key),
                ("--secret-key / QFEX_SECRET_KEY", secret_key),
            )
            if not val
        ]
        parser.error(
            "missing credentials: " + ", ".join(missing) + " — pass the "
            "CLI flag or set the environment variable"
        )
        raise AssertionError("unreachable")  # parser.error() always raises SystemExit
    return public_key, secret_key


# Process exit code of the example scripts when run_leverage_gate refuses
#; examples/bot_supervisor.py does not restart a bot that exits with it.
LEVERAGE_NOT_CONFIRMED_RC = 4


def _leverage_reported(client: _QFEXBaseClient, symbol: str, leverage: int) -> bool:
    return (client.is_position_known(symbol)
            and client.get_position(symbol).leverage == Decimal(leverage))


async def _queried_leverage(client: _QFEXBaseClient, symbol: str, timeout: float) -> Optional[Decimal]:
    """The leverage a get_user_leverage query reports for `symbol`; None
    (unknown, never 0) without an answer, for a symbol the answer does not
    list and for a leverage that is not a finite number."""
    try:
        reported = await asyncio.wait_for(client.get_user_leverage(), timeout)
    except (asyncio.TimeoutError, RuntimeError) as e:
        client.log.warning("get_user_leverage for %s gave no answer (%s)", symbol, type(e).__name__)
        return None
    return reported.get(symbol)


async def run_leverage_gate(
    client: _QFEXBaseClient,
    symbol: str,
    leverage: int,
    trading_enabled: asyncio.Event,
    connect_timeout_s: float,
) -> bool:
    """
    Waits for the trade session to be ready, then sets `leverage` for
    `symbol` — skipping the change if you already have an open position or
    resting orders on that symbol, since QFEX rejects leverage changes in
    that state with a generic, unhelpful error. Never sets
    `trading_enabled` before this resolves, since the MDS feed starts
    delivering callbacks the moment the client's connection context is
    entered, which can race any setup still running here.

    Call this from inside `async with client:`, after
    `await client.wait_trade_ready(...)` — this function does NOT call
    wait_trade_ready itself, since callers that need to do something else
    first (e.g. perpetual_maker.py's fetch_refdata) need that ordering
    control.

    Returns True and sets `trading_enabled` only once the exchange reports
    `leverage` for `symbol`: by a get_user_leverage query before any
    change (then set_user_leverage is not sent at all), or after the ack by
    a position_response or a user_leverage_response (a symbol that
    never had a position gets no position_response). Returns False and
    leaves `trading_enabled` unset on a set_user_leverage timeout or
    rejection, a skipped change while the account sits at a different
    leverage, or no such report within `connect_timeout_s` after the ack
    (symbol missing from the answer, leverage not a finite number, or a
    different leverage).
    The caller decides what to do then (the examples exit with
    LEVERAGE_NOT_CONFIRMED_RC).
    """
    position_known = await client.wait_position_known(symbol, timeout=connect_timeout_s)
    if not position_known:
        client.log.warning(
            "no position_response received for %s within %ss — "
            "proceeding to set leverage anyway without confirming "
            "current position/open-order state first; if this fails, "
            "that's likely why",
            symbol,
            connect_timeout_s,
        )
    else:
        pos = client.get_position(symbol)
        # open_orders or leverage missing from the position_response: unknown,
        # never 0 — no change is sent (orders may rest), the query decides
        orders_unknown = pos.open_orders is None
        if pos.position != 0 or orders_unknown or pos.open_orders != 0:
            if _leverage_reported(client, symbol, leverage):
                client.log.info(
                    "leverage for %s already %sx (open position/orders, "
                    "no change sent)", symbol, leverage,
                )
                trading_enabled.set()
                return True
            if (orders_unknown or pos.leverage is None) and await _queried_leverage(
                    client, symbol, connect_timeout_s) == Decimal(leverage):
                client.log.info(
                    "leverage for %s already %sx (get_user_leverage; position_response "
                    "without open_orders/leverage, no change sent)", symbol, leverage,
                )
                trading_enabled.set()
                return True
            client.log.error(
                "cannot set leverage for %s: existing position=%s "
                "open_orders=%s (QFEX rejects leverage changes while "
                "either is non-zero) and the account reports leverage=%s, "
                "NOT --leverage=%s — not trading",
                symbol,
                pos.position,
                pos.open_orders,
                pos.leverage,
                leverage,
            )
            return False

    if await _queried_leverage(client, symbol, connect_timeout_s) == Decimal(leverage):
        client.log.info("leverage for %s already %sx (get_user_leverage, no change sent)", symbol, leverage)
        trading_enabled.set()
        return True

    try:
        await client.set_user_leverage(symbol, leverage)
    except asyncio.TimeoutError:
        client.log.error(
            "set_user_leverage timed out for %s — not trading; "
            "verify your account's leverage manually",
            symbol,
        )
        return False
    except QFEXTradeError as e:
        client.log.error(
            "set_user_leverage rejected for %s: %s (error_code=%s) "
            "— not trading",
            symbol,
            e,
            e.err.get("error_code"),
        )
        return False

    # The ack alone does not say which leverage is in force; wait for a
    # position_response or a user_leverage_response that reports it.
    loop = asyncio.get_running_loop()
    deadline = loop.time() + connect_timeout_s
    queried: Optional[Decimal] = None
    next_query = loop.time()
    while not _leverage_reported(client, symbol, leverage):
        left = deadline - loop.time()
        if left <= 0:
            client.log.error(
                "set_user_leverage acked for %s, but neither a position_response "
                "nor a user_leverage_response reported %sx within %ss (last "
                "reported: position_response %s, user_leverage_response %s) — not trading",
                symbol, leverage, connect_timeout_s,
                client.get_position(symbol).leverage if client.is_position_known(symbol) else "unknown",
                "unknown" if queried is None else queried,
            )
            return False
        if loop.time() >= next_query:
            # a position_response arriving while this waits is seen by the loop condition
            queried = await _queried_leverage(client, symbol, left)
            if queried == Decimal(leverage):
                break
            next_query = loop.time() + 1.0   # ask again once a second, not more
        await asyncio.sleep(min(0.05, max(left, 0)))
    client.log.info("leverage set: %s -> %sx", symbol, leverage)
    trading_enabled.set()
    return True
