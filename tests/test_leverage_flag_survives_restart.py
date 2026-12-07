"""The leverage-failure report file is deleted only when a bot ends with exit 0,
never when the supervisor starts or starts a bot. A supervisor that finds the file
starts no bot until it is gone — also a supervisor restarted while the reporting bot
still drains (one process trades one symbol). The report and the later exit 4 give
one notification, not two. A missing directory for the file is created. Dummy
scripts instead of the bot (no network).

Run from the repo root:  PYTHONPATH=src:tests:examples python tests/test_leverage_flag_survives_restart.py
"""
import os
import tempfile
import time

from fake_exchange import run_all
import bot_supervisor as S

DRAINS = '''
signal.signal(signal.SIGUSR1, signal.SIG_IGN)   # draining a position: does not exit soon
open(OUT, "a").write("start\\n")
open(os.environ[ENV], "w").close()             # what perpetual_maker does at the failure
time.sleep(5)
'''


def setup(body, make_logs=True):
    tmp = tempfile.mkdtemp()
    out = os.path.join(tmp, "events.txt")
    dummy = os.path.join(tmp, "dummy.py")
    open(dummy, "w").write("import os, signal, sys, time\nOUT=%r\nENV=%r\n" % (out, S.LEVERAGE_FAILED_ENV) + body)
    S.MAKER, S.BOTS = dummy, {"A": ["A"]}
    S.RESTART_DELAY_S, S.WEEKLY_TAKER_TARGET = 0, None
    S.LEVERAGE_FAILED_FLAG = os.path.join(tmp, "logs", "leverage_failed.flag")
    if make_logs:
        os.makedirs(os.path.join(tmp, "logs"))
    notes = []
    S.notify = notes.append
    S.desired_bot = lambda now: "A"
    return out, notes


def steps(sup, seconds, until=lambda: False):
    t = time.time()
    while time.time() - t < seconds and not until():
        sup.step()
        time.sleep(0.05)


def starts(out):
    return open(out).read().split().count("start") if os.path.exists(out) else 0


def kill(*sups):
    for sup in sups:
        if sup.proc is not None:
            sup.proc.kill()
            sup.proc.wait()


def test_supervisor_restarted_during_the_drain_starts_no_second_bot():
    out, notes = setup(DRAINS)
    first = S.Supervisor()
    steps(first, 1.0, until=lambda: first.leverage_locked)
    second = S.Supervisor()                          # the first one ended hard, its bot drains on
    try:
        assert first.leverage_locked and first.proc.poll() is None
        steps(second, 0.5)
        assert second.proc is None and starts(out) == 1, (second.proc, starts(out))
        assert os.path.exists(S.LEVERAGE_FAILED_FLAG)
    finally:
        kill(first, second)


def test_found_file_locks_until_it_is_gone():
    out, notes = setup('open(OUT, "a").write("start\\n")\ntime.sleep(5)\n')
    open(S.LEVERAGE_FAILED_FLAG, "w").close()
    sup = S.Supervisor()
    try:
        steps(sup, 0.4)
        assert sup.proc is None and starts(out) == 0 and os.path.exists(S.LEVERAGE_FAILED_FLAG)
        assert len(notes) == 1, notes
        os.remove(S.LEVERAGE_FAILED_FLAG)
        steps(sup, 1.0, until=lambda: starts(out) == 1)
        assert sup.proc is not None and starts(out) == 1
    finally:
        kill(sup)


def test_report_and_exit_4_notify_once():
    out, notes = setup('signal.signal(signal.SIGUSR1, signal.SIG_IGN)\nopen(os.environ[ENV], "w").close()\n'
                       'time.sleep(0.4)\nsys.exit(4)\n')
    sup = S.Supervisor()
    try:
        steps(sup, 1.5)
        assert sup.leverage_locked and sup.proc is None
        assert len(notes) == 1, notes
    finally:
        kill(sup)


def test_missing_logs_directory_is_created():
    out, notes = setup(DRAINS, make_logs=False)
    sup = S.Supervisor()
    try:
        steps(sup, 1.0, until=lambda: sup.leverage_locked)
        assert sup.leverage_locked and os.path.exists(S.LEVERAGE_FAILED_FLAG)
    finally:
        kill(sup)


def test_exit_0_deletes_the_file():
    out, notes = setup('open(OUT, "a").write("start\\n")\nopen(os.environ[ENV], "w").close()\nsys.exit(0)\n')
    sup = S.Supervisor()
    try:
        sup.step()                                   # starts the bot
        sup.proc.wait()
        sup.step()                                   # reaps exit 0 before it looks at the file
        assert not os.path.exists(S.LEVERAGE_FAILED_FLAG) and not sup.leverage_locked
    finally:
        kill(sup)


if __name__ == "__main__":
    run_all(globals())
