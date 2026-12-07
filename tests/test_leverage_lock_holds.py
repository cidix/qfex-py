"""The lock after exit 4 (leverage not confirmed) holds until the supervisor is
restarted: a pause (want None), the schedule moving to another bot, or the same bot coming
back never lift it; exit 4 also locks while the bot was draining. Real step() calls, with
a dummy script in place of the bot (no network).

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_leverage_lock_holds.py
"""
import os
import tempfile
import time

from qfex2.cli_helpers import LEVERAGE_NOT_CONFIRMED_RC
from fake_exchange import run_all
import bot_supervisor as S


def setup(sleep_s=0.0):
    tmp = tempfile.mkdtemp()
    out = os.path.join(tmp, "events.txt")
    dummy = os.path.join(tmp, "dummy.py")
    open(dummy, "w").write(f'''
import signal, sys, time
signal.signal(signal.SIGUSR1, signal.SIG_IGN)   # the drain request; exits 4 on its own
open({out!r}, "a").write(sys.argv[1] + "\\n")
time.sleep({sleep_s})
sys.exit({LEVERAGE_NOT_CONFIRMED_RC})
''')
    S.MAKER = dummy
    S.BOTS = {"A": ["A"], "B": ["B"]}
    S.RESTART_DELAY_S = 0
    S.MAX_RESTARTS_PER_HOUR = 5
    S.WEEKLY_TAKER_TARGET = None
    S.notify = lambda msg: None
    return S.Supervisor(), out


def run(sup, want, seconds):
    S.desired_bot = lambda now: want
    t = time.time()
    while time.time() - t < seconds:
        sup.step(); time.sleep(0.05)


def starts(out):
    return open(out).read().split() if os.path.exists(out) else []


def test_pause_then_same_bot_no_start():
    sup, out = setup()
    run(sup, "A", 0.8)                     # exit 4
    run(sup, None, 0.3)                    # pause: want None
    run(sup, "A", 0.8)                     # same bot wanted again
    run(sup, "B", 0.8)                     # schedule moves on
    assert starts(out) == ["A"], starts(out)


def test_exit_4_while_draining_locks():
    sup, out = setup(sleep_s=0.6)
    run(sup, "A", 0.2)                     # A runs
    run(sup, "B", 1.2)                     # switch: A is drained, then exits 4
    run(sup, "A", 0.6)
    assert starts(out) == ["A"], starts(out)


if __name__ == "__main__":
    run_all(globals())
