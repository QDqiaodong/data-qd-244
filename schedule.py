"""Clock-driven periodic maintenance with bounded misfire handling."""
from dataclasses import dataclass


# New-style declarations and protection windows use the bounded integer range
# from the specification.  ``advance`` itself intentionally keeps the old,
# unbounded nonnegative clock range.
MAX_PLANNED_TICK = 10**12
MAX_PHASE_DURATION = 10**6
MAX_POOLS = 64
MAX_MAINTENANCE_TASKS = 256
MAX_PHASES = 16


@dataclass(frozen=True)
class Observation:
    name: str
    due: int
    skipped: int
    ran: bool


@dataclass
class _Job:
    due: int
    period: int
    grace: int
    action: object


@dataclass
class _MaintenanceTask:
    name: str
    first: int
    period: int
    grace: int
    pool: str
    durations: tuple
    action: object
    next_due: int


@dataclass
class _Run:
    """The slot currently owning a pool's shared maintenance workspace."""

    task_name: str
    due: int
    next_phase: int
    phase_start: int
    hold_end: int
    failed: bool = False


@dataclass
class _Pool:
    window: object = None  # ``(start, end)`` while a promise is retained
    run: object = None


def _is_int(value):
    # Exact type checks reject ``bool``, which is a subclass of ``int``.
    return type(value) is int


def _overlaps(start, end, other_start, other_end):
    """Return whether two half-open intervals overlap."""
    return start < other_end and other_start < end


class Schedule:
    """Coalesce missed slots, then check the newest slot's execution deadline."""

    def __init__(self):
        self._jobs = {}
        self._maintenance = {}
        self._pools = {}
        self._clock = None
        self._running = False

    def add(self, name, *, first, period, grace, action):
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")
        if (type(name) is not str or not name or name in self._jobs
                or name in self._maintenance
                or any(type(x) is not int for x in (first, period, grace))
                or first < 0 or period < 1 or not 0 <= grace < period or not callable(action)):
            raise ValueError("invalid periodic job")
        self._jobs[name] = _Job(first, period, grace, action)

    def add_maintenance(self, name, *, first, period, grace, pool, durations, action):
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")

        if (type(name) is not str or not name
                or name in self._jobs or name in self._maintenance):
            raise ValueError("invalid maintenance task name")
        if type(pool) is not str or not pool:
            raise ValueError("pool must be a nonempty string")
        if not callable(action):
            raise ValueError("maintenance action must be callable")

        if not all(_is_int(x) for x in (first, period, grace)):
            raise ValueError("planned times must be non-boolean integers")
        if not (0 <= first <= MAX_PLANNED_TICK
                and 1 <= period <= MAX_PLANNED_TICK
                and 0 <= grace < period):
            raise ValueError("invalid first tick, period, or grace")

        if not isinstance(durations, (list, tuple)):
            raise ValueError("durations must be a list or tuple")
        # Copy before validation/commit so later caller mutation cannot affect
        # the registered schedule.
        registered_durations = tuple(durations)
        if not 1 <= len(registered_durations) <= MAX_PHASES:
            raise ValueError("a maintenance task must have 1 to 16 phases")
        if any(not _is_int(d) or not 1 <= d <= MAX_PHASE_DURATION
               for d in registered_durations):
            raise ValueError("phase durations must be integers from 1 to 10^6")

        if len(self._maintenance) >= MAX_MAINTENANCE_TASKS:
            raise ValueError("at most 256 maintenance tasks are supported")
        if pool not in self._pools and len(self._pools) >= MAX_POOLS:
            raise ValueError("at most 64 pools are supported")

        task = _MaintenanceTask(
            name=name,
            first=first,
            period=period,
            grace=grace,
            pool=pool,
            durations=registered_durations,
            action=action,
            next_due=first,
        )
        self._maintenance[name] = task
        if pool not in self._pools:
            self._pools[pool] = _Pool()

    def protect(self, pool, start, end) -> bool:
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")

        if type(pool) is not str or not pool or pool not in self._pools:
            raise ValueError("unknown or invalid pool")
        if not all(_is_int(x) for x in (start, end)):
            raise ValueError("protection endpoints must be non-boolean integers")
        if not (0 <= start <= MAX_PLANNED_TICK and 0 <= end <= MAX_PLANNED_TICK):
            raise ValueError("protection endpoints must be at most 10^12")

        current_tick = self._clock if self._clock is not None else 0
        if start < current_tick or start >= end:
            raise ValueError("invalid protection interval")

        pool_state = self._pools[pool]

        # A pool may retain only one window which has not ended at the latest
        # effective clock tick.
        if pool_state.window is not None and pool_state.window[1] > current_tick:
            return False

        # An already started phase has a credible half-open occupancy.  Do not
        # accept a promise which would intersect it.
        run = pool_state.run
        if run is not None:
            if _overlaps(start, end, run.phase_start, run.hold_end):
                return False

        pool_state.window = (start, end)
        return True

    @staticmethod
    def _interval_fits(start, duration, window):
        end = start + duration
        if window is None:
            return True
        window_start, window_end = window
        return not _overlaps(start, end, window_start, window_end)

    def _candidate(self, task, now):
        """Return ``(due, skipped, expired)`` for the newest unconsumed slot."""
        anchor = task.next_due
        if anchor > now:
            return None
        skipped = (now - anchor) // task.period
        due = anchor + skipped * task.period
        return due, skipped, now - due > task.grace

    def advance(self, now):
        if self._running:
            raise RuntimeError("cannot advance recursively")
        if (type(now) is not int or now < 0
                or self._clock is not None and now < self._clock):
            raise ValueError("time must be a monotone nonnegative integer")
        self._clock = now

        # Half-open occupancies/windows end exactly at their end tick.  Release
        # terminal failed/completed slots whose hold has ended.  Paused slots
        # with phases remaining keep their pool workspace and are not released.
        for pool_state in self._pools.values():
            if pool_state.window is not None and pool_state.window[1] <= now:
                pool_state.window = None
            run = pool_state.run
            if run is None or run.hold_end > now:
                continue
            task = self._maintenance[run.task_name]
            if run.failed or run.next_phase >= len(task.durations):
                pool_state.run = None

        items = []

        # Legacy jobs retain their original candidate and exception behavior.
        for name, job in self._jobs.items():
            if job.due <= now:
                skipped = (now - job.due) // job.period
                due = job.due + skipped * job.period
                items.append((due, name, "old", (job, skipped)))

        for name, task in self._maintenance.items():
            candidate = self._candidate(task, now)
            if candidate is None:
                continue
            due, skipped, expired = candidate
            if expired:
                items.append((due, name, "expire", (task, skipped)))
                continue

            pool_state = self._pools[task.pool]
            # An unstarted slot is eligible only when its pool workspace is
            # free and its complete first phase honors the current promise.
            if pool_state.run is None and self._interval_fits(
                    now, task.durations[0], pool_state.window):
                items.append((due, name, "start", (task, skipped)))

        # Continuation callbacks are ordered by their slot's original due tick
        # and task name together with all other work at this tick.
        for pool_name, pool_state in self._pools.items():
            run = pool_state.run
            if run is None or run.failed:
                continue
            task = self._maintenance[run.task_name]
            phase = run.next_phase
            if phase >= len(task.durations) or now < run.hold_end:
                continue
            if self._interval_fits(now, task.durations[phase], pool_state.window):
                items.append((run.due, run.task_name, "phase",
                              (task, pool_state, phase)))

        items.sort(key=lambda item: (item[0], item[1]))

        outputs = []
        self._running = True
        try:
            for due, name, kind, payload in items:
                if kind == "old":
                    job, skipped = payload
                    # Consume before calling: unknown partial effects are not
                    # retried.
                    job.due = due + job.period
                    allowed = now - due <= job.grace
                    if allowed:
                        job.action(due)
                    outputs.append(Observation(name, due, skipped, allowed))

                elif kind == "expire":
                    task, skipped = payload
                    task.next_due = due + task.period
                    outputs.append(Observation(name, due, skipped, False))

                elif kind == "start":
                    task, skipped = payload
                    pool_state = self._pools[task.pool]

                    # An earlier same-pool candidate in (due, name) order may
                    # have claimed the shared workspace during this advance.
                    if pool_state.run is not None:
                        continue
                    if not self._interval_fits(
                            now, task.durations[0], pool_state.window):
                        continue

                    # Consume the slot before invoking user code.  A raised
                    # callback is therefore never retried by a same-tick
                    # re-advance.
                    task.next_due = due + task.period
                    run = _Run(
                        task_name=name,
                        due=due,
                        next_phase=1,
                        phase_start=now,
                        hold_end=now + task.durations[0],
                    )
                    pool_state.run = run
                    try:
                        task.action(due, 0, now)
                    except BaseException:
                        run.failed = True
                        raise
                    outputs.append(Observation(name, due, skipped, True))

                else:  # continuation phase
                    task, pool_state, phase = payload
                    run = pool_state.run
                    if (run is None or run.failed
                            or run.next_phase != phase
                            or now < run.hold_end
                            or not self._interval_fits(
                                now, task.durations[phase], pool_state.window)):
                        continue

                    # Reserve the phase's full declared half-open occupancy
                    # before user code runs, including when it raises.
                    run.phase_start = now
                    run.hold_end = now + task.durations[phase]
                    run.next_phase = phase + 1
                    try:
                        task.action(run.due, phase, now)
                    except BaseException:
                        run.failed = True
                        raise

        finally:
            self._running = False

        return tuple(outputs)
