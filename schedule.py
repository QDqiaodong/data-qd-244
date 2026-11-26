"""Clock-driven periodic maintenance with bounded misfire handling."""
from dataclasses import dataclass


@dataclass
class _Job:
    due: int
    period: int
    grace: int
    action: object


@dataclass(frozen=True)
class Observation:
    name: str
    due: int
    skipped: int
    ran: bool


class Schedule:
    """Coalesce missed slots, then check the newest slot's execution deadline."""

    def __init__(self):
        self._jobs = {}
        self._clock = None
        self._running = False

    def add(self, name, *, first, period, grace, action):
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")
        if (type(name) is not str or not name or name in self._jobs
                or any(type(x) is not int for x in (first, period, grace))
                or first < 0 or period < 1 or not 0 <= grace < period or not callable(action)):
            raise ValueError("invalid periodic job")
        self._jobs[name] = _Job(first, period, grace, action)

    def advance(self, now):
        if self._running:
            raise RuntimeError("cannot advance recursively")
        if (type(now) is not int or now < 0
                or self._clock is not None and now < self._clock):
            raise ValueError("time must be a monotone nonnegative integer")
        self._clock = now
        candidates = []
        for name, job in self._jobs.items():
            if job.due <= now:
                skipped = (now - job.due) // job.period
                due = job.due + skipped * job.period
                candidates.append((due, name, skipped))
        outputs = []
        self._running = True
        try:
            for due, name, skipped in sorted(candidates):
                job = self._jobs[name]
                # Consume before calling: unknown partial effects are not retried.
                job.due = due + job.period
                allowed = now - due <= job.grace
                if allowed:
                    job.action(due)
                outputs.append(Observation(name, due, skipped, allowed))
        finally:
            self._running = False
        return tuple(outputs)
