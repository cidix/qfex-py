"""(1) while the position is unknown, the drain's log line says so and does not
claim that exits are managed (the tick places and cancels nothing then); (2) the
supervisor locks as soon as the bot reports a leverage failure, not only at exit 4 —
a bot that drains an open or unknown position after the failure may run for a long
time, and must not look like a healthy bot meanwhile. Invented data, a dummy script
instead of the bot (no network).

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_drain_unknown_and_early_lock.py
"""
import asyncio
import logging
import os
import tempfile
import time

from qfex2.perpetual_market_making import drain_until_flat
from fake_exchange import SYM, run_all
import bot_supervisor as S
import test_take_profit_maker as tp_maker


async def test_drain_line_names_an_unknown_position_as_unknown():
    s, c = tp_maker.make("0.01")
    c._position_unknown.add(SYM)                     # e.g. an incomplete position_response
    lines = []

    class H(logging.Handler):
        def emit(self, r):
            if "DRAIN waiting" in r.getMessage():
                lines.append(r.getMessage())
    c.log.addHandler(H())
    t = asyncio.create_task(drain_until_flat(c, s, SYM, lambda: None, poll_s=0.01, confirm_s=0.01))
    await asyncio.sleep(0.1)
    t.cancel()
    await asyncio.gather(t, return_exceptions=True)
    assert lines and "UNKNOWN" in lines[0] and "still managed" not in lines[0], lines
    c._position_unknown.discard(SYM)
    lines.clear()
    t = asyncio.create_task(drain_until_flat(c, s, SYM, lambda: None, poll_s=0.01, confirm_s=0.01))
    await asyncio.sleep(0.1)
    t.cancel()
    await asyncio.gather(t, return_exceptions=True)
    assert lines and "0.01" in lines[0] and "UNKNOWN" not in lines[0], lines      # a known position as before


def test_supervisor_locks_at_the_leverage_failure_report():
    tmp = tempfile.mkdtemp()
    out = os.path.join(tmp, "events.txt")
    dummy = os.path.join(tmp, "dummy.py")
    open(dummy, "w").write(f'''
import os, signal, sys, time
signal.signal(signal.SIGUSR1, signal.SIG_IGN)       # draining a position: does not exit soon
open({out!r}, "a").write(sys.argv[1] + "\\n")
open(os.environ["{S.LEVERAGE_FAILED_ENV}"], "w").close()   # what perpetual_maker does at the failure
time.sleep(5)
''')
    S.MAKER = dummy
    S.BOTS = {"A": ["A"], "B": ["B"]}
    S.RESTART_DELAY_S = 0
    S.WEEKLY_TAKER_TARGET = None
    S.LEVERAGE_FAILED_FLAG = os.path.join(tmp, "leverage_failed.flag")
    notes = []
    S.notify = notes.append
    S.desired_bot = lambda now: "A"
    sup = S.Supervisor()
    t = time.time()
    while time.time() - t < 1.0 and not sup.leverage_locked:
        sup.step()
        time.sleep(0.05)
    try:
        assert sup.leverage_locked, "no lock while the bot still runs"
        assert sup.proc is not None and sup.proc.poll() is None        # locked before any exit code
        assert notes and "leverage" in notes[0], notes
    finally:
        if sup.proc is not None:
            sup.proc.kill()
            sup.proc.wait()


if __name__ == "__main__":
    run_all(globals())
