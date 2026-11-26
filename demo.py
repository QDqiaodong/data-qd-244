from pathlib import Path
from tempfile import TemporaryDirectory

from schedule import Schedule


def run():
    with TemporaryDirectory() as tmp:
        outcome = Path(tmp) / "maintenance.txt"

        def maintain(due):
            with outcome.open("a") as run_log:
                print(f"completed slot {due}", file=run_log)

        schedule = Schedule()
        schedule.add("warm", first=10, period=10, grace=2, action=maintain)
        expired, = schedule.advance(17)
        current, = schedule.advance(42)
        assert not expired.ran and current.ran and current.skipped == 2
        assert schedule.advance(42) == ()
        return expired.due, current.skipped, outcome.read_text().strip()


if __name__ == "__main__":
    expired, skipped, result = run()
    print(f"expired slot {expired}; coalesced {skipped}; {result}")
