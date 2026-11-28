"""Clock-driven periodic maintenance with bounded misfire handling."""
import os
import sqlite3
from dataclasses import dataclass


# New-style declarations and protection windows use the bounded integer range
# from the specification.  ``advance`` itself intentionally keeps the old,
# unbounded nonnegative clock range when reports are not enabled.
MAX_PLANNED_TICK = 10**12
MAX_PHASE_DURATION = 10**6
MAX_POOLS = 64
MAX_MAINTENANCE_TASKS = 256
MAX_PHASES = 16
MAX_REPORT_SOURCES = 16
MAX_NAME_LENGTH = 64
MAX_REPORT_PAYLOAD = 4096

# Bounds specific to the on-demand repair promise capability.  The legacy
# interfaces deliberately keep their own, larger limits.
MAX_REPAIRS = 4
MAX_REPAIR_POOLS = 3
MAX_REPAIR_PLAN_WINDOW = 24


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
    repair: object = None  # ``(start, end)`` while a repair phase occupies it


@dataclass
class _Repair:
    """An accepted on-demand repair promise and its live scheduling state."""

    name: str
    earliest: int
    inspect_by: int
    deadline: int
    inspect_duration: int
    deliver_duration: int
    inspect_pools: tuple
    deliver_pools: tuple
    inspect: object
    deliver: object
    status: str = "waiting"  # waiting | inspected | delivered | failed
    inspect_start: object = None
    inspect_end: object = None
    inspect_pool: object = None
    deliver_start: object = None
    deliver_end: object = None
    deliver_pool: object = None
    material: object = None
    workspace_held: bool = False
    # A failed phase still physically occupies its pool to this endpoint, so
    # the shared workspace cannot be handed to another repair before it.
    workspace_blocked_until: object = None


@dataclass
class _Report:
    name: str
    first: int
    period: int
    grace: int
    collect: object
    next_due: int


@dataclass(frozen=True)
class _PendingSample:
    name: str
    due: int
    payload: bytes


class ReportConflictError(ValueError, RuntimeError):
    """A receiver record disagrees with the locally retained sample."""


def _is_int(value):
    # Exact type checks reject ``bool``, which is a subclass of ``int``.
    return type(value) is int


def _valid_name(value):
    return type(value) is str and 1 <= len(value) <= MAX_NAME_LENGTH


def _overlaps(start, end, other_start, other_end):
    """Return whether two half-open intervals overlap."""
    return start < other_end and other_start < end


class Schedule:
    """Coalesce missed slots, then check the newest slot's execution deadline."""

    def __init__(self, report_db=None, report_agent=None, receiver=None):
        self._jobs = {}
        self._maintenance = {}
        self._reports = {}
        self._repairs = {}
        self._repair_order = []
        self._pools = {}
        self._clock = None
        self._running = False
        self._db = None
        self._db_path = None
        self._agent = None
        self._receiver = None
        self._pending = None
        self._append_tick = None

        report_values = (report_db, report_agent, receiver)
        self._reports_enabled = any(value is not None for value in report_values)
        if not self._reports_enabled:
            return

        if any(value is None for value in report_values):
            raise ValueError(
                "report_db, report_agent, and receiver must be provided together")
        if not _valid_name(report_agent):
            raise ValueError(
                "report_agent must be a 1 to 64 character nonempty string")
        if (not all(callable(getattr(receiver, method, None))
                    for method in ("append", "lookup"))):
            raise ValueError(
                "receiver must provide callable append(key, payload) and "
                "lookup(key) methods")

        if not isinstance(report_db, (str, os.PathLike)):
            raise ValueError("report_db must be a filesystem path")
        path = os.fspath(report_db)
        if not path:
            raise ValueError("report_db must be a nonempty path")
        if path != ":memory:" and os.path.isdir(path):
            path = os.path.join(path, "schedule_reports.sqlite3")
        if path != ":memory:":
            parent = os.path.dirname(os.path.abspath(path))
            os.makedirs(parent, exist_ok=True)

        self._agent = report_agent
        self._receiver = receiver
        self._db_path = path
        self._db = sqlite3.connect(path)
        try:
            self._db.row_factory = sqlite3.Row
            # Make local acceptance records durable before calling the remote
            # receiver.  Tests terminate the process directly, and FULL asks
            # SQLite to flush commits through the operating system.
            self._db.execute("PRAGMA synchronous=FULL")
            self._create_report_schema()
            self._load_report_state()
        except BaseException:
            self._db.close()
            self._db = None
            raise

    def _create_report_schema(self):
        with self._db:
            self._db.execute(
                """
                CREATE TABLE IF NOT EXISTS report_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    agent TEXT NOT NULL,
                    clock INTEGER,
                    append_tick INTEGER
                )
                """
            )
            self._db.execute(
                """
                CREATE TABLE IF NOT EXISTS report_sources (
                    name TEXT PRIMARY KEY,
                    first_tick INTEGER NOT NULL,
                    period INTEGER NOT NULL,
                    grace INTEGER NOT NULL,
                    next_due INTEGER NOT NULL
                )
                """
            )
            self._db.execute(
                """
                CREATE TABLE IF NOT EXISTS pending_sample (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    name TEXT NOT NULL,
                    due INTEGER NOT NULL,
                    payload BLOB NOT NULL
                )
                """
            )
            self._db.execute(
                "INSERT OR IGNORE INTO report_meta(id, agent) VALUES (1, ?)",
                (self._agent,),
            )

    def _load_report_state(self):
        row = self._db.execute(
            "SELECT agent, clock, append_tick FROM report_meta WHERE id = 1"
        ).fetchone()
        if row["agent"] != self._agent:
            raise ValueError(
                "report_db is already bound to a different report_agent")
        self._clock = row["clock"]
        self._append_tick = row["append_tick"]

        pending_row = self._db.execute(
            "SELECT name, due, payload FROM pending_sample WHERE id = 1"
        ).fetchone()
        if pending_row is None:
            self._pending = None
        else:
            self._pending = _PendingSample(
                pending_row["name"],
                pending_row["due"],
                bytes(pending_row["payload"]),
            )

    def close(self):
        """Close the local report database connection, if reports are enabled."""
        if self._db is not None:
            self._db.close()
            self._db = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    def __del__(self):
        # Let ordinary temporary/restart simulations release SQLite promptly.
        try:
            self.close()
        except Exception:
            pass

    def add(self, name, *, first, period, grace, action):
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")
        if (not _valid_name(name) or name in self._jobs
                or name in self._maintenance or name in self._reports
                or name in self._repairs
                or any(type(x) is not int for x in (first, period, grace))
                or first < 0 or period < 1 or not 0 <= grace < period
                or not callable(action)):
            raise ValueError("invalid periodic job")
        self._jobs[name] = _Job(first, period, grace, action)

    def add_maintenance(self, name, *, first, period, grace, pool, durations, action):
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")

        if (not _valid_name(name)
                or name in self._jobs or name in self._maintenance
                or name in self._reports or name in self._repairs):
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

    def add_report(self, name, *, first, period, grace, collect):
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")
        if not self._reports_enabled:
            raise ValueError(
                "reports are not enabled; provide report_db, report_agent, "
                "and receiver to Schedule(...)")
        if (not _valid_name(name)
                or name in self._jobs or name in self._maintenance
                or name in self._reports or name in self._repairs):
            raise ValueError("invalid report name")
        if len(self._reports) >= MAX_REPORT_SOURCES:
            raise ValueError("at most 16 report sources are supported")
        if not all(_is_int(value) for value in (first, period, grace)):
            raise ValueError("report times must be non-boolean integers")
        if not (0 <= first <= MAX_PLANNED_TICK
                and 1 <= period <= MAX_PLANNED_TICK
                and 0 <= grace < period):
            raise ValueError("invalid report first tick, period, or grace")
        if not callable(collect):
            raise ValueError("collect must be callable")

        row = self._db.execute(
            """
            SELECT first_tick, period, grace, next_due
            FROM report_sources WHERE name = ?
            """,
            (name,),
        ).fetchone()
        if row is None:
            source_count = self._db.execute(
                "SELECT COUNT(*) AS count FROM report_sources"
            ).fetchone()["count"]
            if source_count >= MAX_REPORT_SOURCES:
                raise ValueError("at most 16 report sources are supported")
            next_due = first
            with self._db:
                self._db.execute(
                    """
                    INSERT INTO report_sources(
                        name, first_tick, period, grace, next_due
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (name, first, period, grace, next_due),
                )
        else:
            if (row["first_tick"] != first or row["period"] != period
                    or row["grace"] != grace):
                raise ValueError(
                    "restarted report declaration has different name or plan")
            next_due = row["next_due"]

        self._reports[name] = _Report(
            name=name,
            first=first,
            period=period,
            grace=grace,
            collect=collect,
            next_due=next_due,
        )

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
        # accept a promise which would intersect it.  Repair phases actually
        # occupying this pool are real occupancies in exactly the same way.
        run = pool_state.run
        if run is not None:
            if _overlaps(start, end, run.phase_start, run.hold_end):
                return False
        if pool_state.repair is not None:
            if _overlaps(start, end, pool_state.repair[0], pool_state.repair[1]):
                return False

        # The new window must keep every accepted, non-failed repair promise
        # deliverable on time.  Unstarted repair phases may be re-planned;
        # phases already running cannot move.  Rejection leaves all prior
        # promises untouched and runs no callbacks.
        if not self._repairs_feasible(extra_windows={pool: (start, end)}):
            return False

        pool_state.window = (start, end)
        return True

    def reserve_repair(self, name, *, earliest, inspect_by, deadline,
                       durations, pools, inspect, deliver) -> bool:
        """Accept an on-demand repair promise, or refuse without side effects."""
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")

        if not _valid_name(name) or name in self._jobs or name in self._maintenance \
                or name in self._reports or name in self._repairs:
            raise ValueError("invalid repair name")
        if not all(_is_int(value) for value in
                   (earliest, inspect_by, deadline)):
            raise ValueError("repair time points must be non-boolean integers")
        current_tick = self._clock if self._clock is not None else 0
        if not (current_tick <= earliest <= inspect_by <= deadline):
            raise ValueError("repair time points must be ordered and not in the past")
        if deadline - earliest > MAX_REPAIR_PLAN_WINDOW:
            raise ValueError("repair planning window must span at most 24 ticks")

        if not isinstance(durations, (list, tuple)) or len(durations) != 2:
            raise ValueError("repair durations must be two positive integers")
        inspect_duration, deliver_duration = durations
        if (not _is_int(inspect_duration) or not _is_int(deliver_duration)
                or not 1 <= inspect_duration <= MAX_PHASE_DURATION
                or not 1 <= deliver_duration <= MAX_PHASE_DURATION):
            raise ValueError("repair phase durations must be positive integers")

        if not isinstance(pools, (list, tuple)) or len(pools) != 2:
            raise ValueError("pools must be two nonempty groups of pool names")
        inspect_group, deliver_group = pools
        if not isinstance(inspect_group, (list, tuple)) \
                or not isinstance(deliver_group, (list, tuple)) \
                or not inspect_group or not deliver_group:
            raise ValueError("each repair pool group must be nonempty")
        inspect_pools = tuple(inspect_group)
        deliver_pools = tuple(deliver_group)
        if any(type(pool) is not str or not pool or pool not in self._pools
               for pool in inspect_pools + deliver_pools):
            raise ValueError("repair pools must be registered nonempty pool names")
        if len(set(inspect_pools + deliver_pools)) > MAX_REPAIR_POOLS:
            raise ValueError("a repair may involve at most three pools")
        if not callable(inspect) or not callable(deliver):
            raise ValueError("repair callbacks must be callable")

        active = [repair for repair in self._repairs.values()
                  if repair.status in ("waiting", "inspected")]
        if len(active) >= MAX_REPAIRS:
            raise ValueError("at most four live repairs are supported")

        repair = _Repair(
            name=name,
            earliest=earliest,
            inspect_by=inspect_by,
            deadline=deadline,
            inspect_duration=inspect_duration,
            deliver_duration=deliver_duration,
            inspect_pools=inspect_pools,
            deliver_pools=deliver_pools,
            inspect=inspect,
            deliver=deliver,
        )

        # Refusal runs no callbacks and leaves no occupancy behind.
        if not self._repairs_feasible(candidate=repair):
            return False

        self._repairs[name] = repair
        self._repair_order.append(name)
        return True

    def repair_status(self, name) -> str:
        if type(name) is not str or name not in self._repairs:
            raise ValueError("unknown repair name")
        return self._repairs[name].status

    @staticmethod
    def _interval_free(start, end, obstacles):
        """Half-open interval against a list of half-open obstacles."""
        return all(not _overlaps(start, end, other_start, other_end)
                   for other_start, other_end in obstacles)

    def _marker_owner(self, pool_name, marker):
        for repair in self._repairs.values():
            if repair.inspect_pool == pool_name \
                    and repair.inspect_start == marker[0] \
                    and repair.inspect_end == marker[1]:
                return repair
            if repair.deliver_pool == pool_name \
                    and repair.deliver_start == marker[0] \
                    and repair.deliver_end == marker[1]:
                return repair
        return None

    def _repairs_feasible(self, candidate=None, extra_windows=None,
                          locked=None, exclude=()):
        """Decide whether every live repair promise can be honored on time.

        The scheduler runs an eager, deterministic policy, so feasibility is
        tested by simulating that exact policy tick by tick rather than by a
        search whose answer the runtime could not reproduce.  Started phases
        are fixed; unstarted phases are placed as early as real constraints
        allow.  A single shared workspace serves one repair at a time,
        including the gap between its two phases.  Bounds are tiny (at most four
        repairs, three pools, twenty-four ticks), so the simulation is cheap.

        ``locked`` fixes one repair's inspection as if it had just run,
        ``{id(repair): (pool, start, end)}``; ``exclude`` drops repairs when
        deciding which over-committed promise must fail.
        """
        extra_windows = extra_windows or {}
        locked = locked or {}
        excluded_ids = {id(repair) for repair in exclude}

        repairs = [repair for repair in self._repairs.values()
                   if repair.status in ("waiting", "inspected")
                   and id(repair) not in excluded_ids]
        if candidate is not None:
            repairs.append(candidate)
        if not repairs:
            return True

        now = self._clock if self._clock is not None else 0
        order_index = {name: i for i, name in enumerate(self._repair_order)}

        def accepted_order(repair):
            return order_index.get(repair.name, len(order_index))

        # Per-pool half-open occupancies and protection windows used by the
        # simulation.  Terminal (delivered/failed) repair markers and running
        # maintenance are fixed obstacles; live repair markers are produced by
        # the simulation itself.
        live_ids = {id(repair) for repair in repairs}
        pool_busy = {pool_name: [] for pool_name in self._pools}
        windows = {pool_name: [] for pool_name in self._pools}
        for pool_name, pool_state in self._pools.items():
            if pool_state.window is not None:
                windows[pool_name].append(pool_state.window)
            run = pool_state.run
            if run is not None:
                pool_busy[pool_name].append(
                    (run.phase_start, run.hold_end))
            if pool_state.repair is not None:
                owner = self._marker_owner(pool_name, pool_state.repair)
                if owner is None or id(owner) not in live_ids:
                    pool_busy[pool_name].append(pool_state.repair)
        for pool_name, window in extra_windows.items():
            windows[pool_name].append(window)

        # Local per-repair simulation state, never touching the real objects.
        sim = {}
        for repair in repairs:
            if id(repair) in locked:
                pool_name, start, end = locked[id(repair)]
                state = {"status": "inspected", "inspect_pool": pool_name,
                         "inspect_start": start, "inspect_end": end,
                         "deliver_pool": None, "deliver_start": None,
                         "deliver_end": None, "held": True}
                pool_busy[pool_name].append((start, end))
            elif repair.status == "inspected":
                state = {"status": "inspected",
                         "inspect_pool": repair.inspect_pool,
                         "inspect_start": repair.inspect_start,
                         "inspect_end": repair.inspect_end,
                         "deliver_pool": None, "deliver_start": None,
                         "deliver_end": None, "held": True}
                pool_busy[repair.inspect_pool].append(
                    (repair.inspect_start, repair.inspect_end))
            else:
                state = {"status": "waiting", "inspect_pool": None,
                         "inspect_start": None, "inspect_end": None,
                         "deliver_pool": None, "deliver_start": None,
                         "deliver_end": None, "held": False}
            sim[id(repair)] = state

        def free(pool_name, start, end):
            return self._interval_free(start, end, pool_busy[pool_name]) \
                and self._interval_free(start, end, windows[pool_name])

        def workspace_owner_state():
            for repair in repairs:
                state = sim[id(repair)]
                if state["status"] == "inspected" and state["held"]:
                    return repair, state
            return None

        def try_deliver(repair, state, tick):
            if tick < state["inspect_end"]:
                return False
            end = tick + repair.deliver_duration
            if end > repair.deadline:
                return False
            for pool_name in repair.deliver_pools:
                # An ended inspection marker merely touches the new interval.
                if not free(pool_name, tick, end):
                    continue
                state["deliver_pool"] = pool_name
                state["deliver_start"] = tick
                state["deliver_end"] = end
                state["status"] = "delivered"
                state["held"] = False
                pool_busy[pool_name].append((tick, end))
                return True
            return False

        def try_inspect(repair, state, tick):
            if tick < repair.earliest:
                return False
            end = tick + repair.inspect_duration
            if end > repair.inspect_by:
                return False
            for pool_name in repair.inspect_pools:
                if not free(pool_name, tick, end):
                    continue
                state["inspect_pool"] = pool_name
                state["inspect_start"] = tick
                state["inspect_end"] = end
                state["status"] = "inspected"
                state["held"] = True
                pool_busy[pool_name].append((tick, end))
                return True
            return False

        horizon = max(repair.deadline for repair in repairs)
        for tick in range(now, horizon + 1):
            # The workspace owner's delivery always goes first.
            owned = workspace_owner_state()
            if owned is not None:
                repair, state = owned
                try_deliver(repair, state, tick)
            else:
                waiting = [r for r in repairs
                           if sim[id(r)]["status"] == "waiting"]
                waiting.sort(key=lambda r: (
                    r.inspect_by, r.deadline, accepted_order(r)))
                for repair in waiting:
                    if try_inspect(repair, sim[id(repair)], tick):
                        break

        return all(sim[id(r)]["status"] == "delivered" for r in repairs)

    def _mark_repair_failed(self, repair):
        repair.status = "failed"
        # The logical promise is dead and never rerun, but the failed phase's
        # real pool occupancy stands until its declared endpoint.  The shared
        # workspace therefore stays blocked until that endpoint, after which
        # another repair may inspect even though this marker is retained.
        repair.workspace_held = False
        if repair.deliver_end is not None:
            repair.workspace_blocked_until = repair.deliver_end
        elif repair.inspect_end is not None:
            repair.workspace_blocked_until = repair.inspect_end

    def _workspace_owner(self):
        for name in self._repair_order:
            repair = self._repairs.get(name)
            if repair is not None and repair.status in ("waiting", "inspected") \
                    and repair.workspace_held:
                return repair
        return None

    def _workspace_blocked_until(self, now):
        """Earliest tick at which a failed occupancy frees the workspace."""
        endpoints = [repair.workspace_blocked_until
                     for repair in self._repairs.values()
                     if repair.status == "failed"
                     and repair.workspace_blocked_until is not None
                     and repair.workspace_blocked_until > now]
        return min(endpoints) if endpoints else None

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

    def _live_repairs(self):
        return [self._repairs[name] for name in self._repair_order
                if self._repairs[name].status in ("waiting", "inspected")]

    def _release_finished_repairs(self, now):
        """Release physical pool occupancies at their declared endpoint.

        A live (waiting/inspected) repair keeps even an ended inspection marker
        until its delivery starts: the interval records a phase that really ran
        and remains the workspace's anchor.  Only terminal repairs release a
        marker whose endpoint has passed, after their hold obligation ends.
        """
        for repair in self._repairs.values():
            if repair.status in ("waiting", "inspected"):
                continue
            # delivered or failed: retain the actual occupancy to its endpoint.
            pool_name = (repair.deliver_pool if repair.deliver_pool is not None
                         else repair.inspect_pool)
            if pool_name is None:
                continue
            pool_state = self._pools[pool_name]
            if pool_state.repair is not None \
                    and pool_state.repair[1] <= now:
                pool_state.repair = None

    def _fail_infeasible_repairs(self):
        """Mark promises that real time has made impossible as failed.

        Time cannot be backfilled: a promise with no feasible completion from
        the real clock tick is failed rather than given fabricated phases, and
        no callback runs for a phase that never executes.  When promises are
        jointly over-committed, the least urgent live promise is failed so the
        remaining commitments stay deliverable.
        """
        def urgency(repair):
            # Smaller is more urgent: inspected (workspace already claimed),
            # then earlier deadlines, inspection limits, acceptance order.
            return (0 if repair.status == "inspected" else 1,
                    repair.deadline, repair.inspect_by,
                    self._repair_order.index(repair.name))

        while not self._repairs_feasible():
            live = self._live_repairs()
            if not live:
                break
            victim = max(live, key=urgency)
            # If dropping the least urgent promise still leaves no feasible
            # set, this promise was individually impossible anyway; fail it and
            # loop again to resolve the rest.
            self._mark_repair_failed(victim)

    def _run_repair_phases(self, now):
        """Eagerly start/continue at most one repair phase at this tick.

        Repair promises take precedence over periodic maintenance: a repair
        phase that must run now physically claims its pool, and maintenance
        observing the claim loses the slot through its ordinary grace logic.
        Only real occupancies block maintenance; planned intervals do not.
        """
        owner = self._workspace_owner()
        if owner is not None and owner.status == "inspected":
            self._try_deliver(owner, now)
            return

        # A failed phase keeps its real occupancy and the shared workspace
        # blocked until its declared endpoint; no other repair may inspect
        # before then even if its own candidate pool looks idle.
        if self._workspace_blocked_until(now) is not None:
            return

        candidates = [repair for repair in self._live_repairs()
                      if repair.status == "waiting"]
        candidates.sort(key=lambda repair: (
            repair.inspect_by, repair.deadline,
            self._repair_order.index(repair.name)))
        for repair in candidates:
            if self._try_inspect(repair, now):
                return

    def _try_inspect(self, repair, now):
        if now < repair.earliest:
            return False
        inspect_end = now + repair.inspect_duration
        if inspect_end > repair.inspect_by:
            return False
        for pool_name in repair.inspect_pools:
            pool_state = self._pools[pool_name]
            if pool_state.repair is not None or pool_state.run is not None:
                continue
            if not self._interval_fits(
                    now, repair.inspect_duration, pool_state.window):
                continue
            # Starting here must leave a feasible completion for every promise.
            # Validate the locked inspection placement before any callback or
            # state change, so a rejected attempt leaves nothing behind.
            if not self._repairs_feasible(
                    locked={id(repair): (pool_name, now, inspect_end)}):
                continue

            repair.status = "inspected"
            repair.inspect_start = now
            repair.inspect_end = inspect_end
            repair.inspect_pool = pool_name
            repair.workspace_held = True
            pool_state.repair = (now, inspect_end)
            try:
                material = repair.inspect(pool_name, now)
            except BaseException:
                # The declared occupancy still stands until its endpoint; the
                # failed promise never runs again and frees the workspace.
                self._mark_repair_failed(repair)
                raise
            repair.material = material
            return True
        return False

    def _try_deliver(self, repair, now):
        if now < repair.inspect_end:
            return False
        deliver_end = now + repair.deliver_duration
        if deliver_end > repair.deadline:
            return False
        for pool_name in repair.deliver_pools:
            pool_state = self._pools[pool_name]
            # An ended inspection marker only touches the new occupancy at its
            # endpoint, which half-open semantics allow; only a real overlap or
            # a concurrent maintenance run blocks this pool.
            marker = pool_state.repair
            if marker is not None and marker[1] > now:
                continue
            if pool_state.run is not None and _overlaps(
                    now, deliver_end,
                    pool_state.run.phase_start, pool_state.run.hold_end):
                continue
            if not self._interval_fits(
                    now, repair.deliver_duration, pool_state.window):
                continue
            repair.deliver_start = now
            repair.deliver_end = deliver_end
            repair.deliver_pool = pool_name
            # If delivery uses a different pool than the inspection, clear the
            # inspection pool's ended marker; it recorded a phase that has run
            # and no longer represents a live occupancy.
            if repair.inspect_pool != pool_name:
                inspect_state = self._pools[repair.inspect_pool]
                if inspect_state.repair is not None \
                        and inspect_state.repair[1] <= now:
                    inspect_state.repair = None
            # Replace the ended inspection marker (if any) with the live
            # delivery occupancy starting at this tick.
            pool_state.repair = (now, deliver_end)
            try:
                repair.deliver(pool_name, now, repair.material)
            except BaseException:
                self._mark_repair_failed(repair)
                raise
            repair.status = "delivered"
            repair.workspace_held = False
            return True
        return False

    def advance(self, now):
        if self._running:
            raise RuntimeError("cannot advance recursively")
        if type(now) is not int or now < 0:
            raise ValueError("time must be a monotone nonnegative integer")
        if self._reports_enabled and now > MAX_PLANNED_TICK:
            raise ValueError("report advance tick must be at most 10^12")
        if self._clock is not None and now < self._clock:
            raise ValueError("time must be a monotone nonnegative integer")
        self._clock = now
        if self._reports_enabled:
            self._persist_clock(now)

        self._running = True
        try:
            outputs = self._advance_locked(now)
        finally:
            self._running = False
        return tuple(outputs)

    def _advance_locked(self, now):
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

        # Repair pool occupancies likewise release exactly at their endpoint.
        self._release_finished_repairs(now)
        # Promises that real time has made impossible fail without callbacks.
        self._fail_infeasible_repairs()

        # Repair promises run first: a phase due now physically claims its pool
        # before periodic maintenance candidates are evaluated.
        self._run_repair_phases(now)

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
            # A repair phase really occupying the pool is a physical conflict;
            # merely planned (not yet started) repair intervals are not.
            if (pool_state.run is None and pool_state.repair is None
                    and self._interval_fits(
                        now, task.durations[0], pool_state.window)):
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
            if (pool_state.repair is None
                    and self._interval_fits(
                        now, task.durations[phase], pool_state.window)):
                items.append((run.due, run.task_name, "phase",
                              (task, pool_state, phase)))

        items.sort(key=lambda item: (item[0], item[1]))

        outputs = []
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
                if pool_state.run is not None \
                        or pool_state.repair is not None:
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
                        or pool_state.repair is not None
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

        # Reports are a separate promise: sampling accepts one durable
        # sample, while receiver confirmation releases its delivery slot.
        self._process_reports(now)
        return outputs

    def _persist_clock(self, now):
        with self._db:
            self._db.execute(
                "UPDATE report_meta SET clock = ? WHERE id = 1", (now,))

    def _report_key(self, sample):
        return (self._agent, sample.name, sample.due)

    def _confirm_pending_by_lookup(self):
        """Query the retained sample once.

        Returns ``True`` only when the receiver gives positive evidence that
        the exact bytes are committed.  ``False`` means absent or unknown.
        A conflicting record is an integrity error and retains the sample.
        """
        sample = self._pending
        try:
            stored = self._receiver.lookup(self._report_key(sample))
        except TimeoutError:
            return False

        if stored is None:
            return False
        if stored == sample.payload:
            self._clear_pending()
            return True

        raise ReportConflictError(
            "receiver has different bytes for "
            f"{self._report_key(sample)!r}; retained local sample")

    def _reserve_append_quota(self, now):
        self._append_tick = now
        with self._db:
            self._db.execute(
                "UPDATE report_meta SET append_tick = ? WHERE id = 1", (now,))

    def _append_pending_if_allowed(self, now):
        sample = self._pending
        if sample is None or self._append_tick == now:
            return

        # Persist the per-tick reservation before entering receiver code.  A
        # crash after this commit but before/during append still consumes the
        # agent's one append opportunity for this tick.
        self._reserve_append_quota(now)
        try:
            self._receiver.append(self._report_key(sample), sample.payload)
        except TimeoutError:
            # The call may or may not have committed.  Keep the sample and let
            # a later advance resolve it by lookup or an idempotent append.
            return

        # A normal append return is the receiver's commit acknowledgement.
        self._clear_pending()

    def _clear_pending(self):
        with self._db:
            self._db.execute("DELETE FROM pending_sample WHERE id = 1")
        self._pending = None

    def _accept_sample(self, report, due, next_due, payload):
        sample = _PendingSample(report.name, due, payload)
        with self._db:
            self._db.execute(
                "UPDATE report_sources SET next_due = ? WHERE name = ?",
                (next_due, report.name),
            )
            self._db.execute(
                """
                INSERT OR REPLACE INTO pending_sample(
                    id, name, due, payload
                ) VALUES (1, ?, ?, ?)
                """,
                (report.name, due, sqlite3.Binary(payload)),
            )
        report.next_due = next_due
        self._pending = sample

    def _expire_report_slot(self, report, due):
        next_due = due + report.period
        with self._db:
            self._db.execute(
                "UPDATE report_sources SET next_due = ? WHERE name = ?",
                (next_due, report.name),
            )
        report.next_due = next_due

    def _process_reports(self, now):
        if not self._reports_enabled:
            return

        if self._pending is not None:
            confirmed = self._confirm_pending_by_lookup()
            if not confirmed:
                self._append_pending_if_allowed(now)
            if self._pending is not None:
                # The receiver record is absent/unknown or this tick's append
                # opportunity is already spent.  Do not accept another sample.
                return

        candidates = []
        for report in self._reports.values():
            anchor = report.next_due
            if anchor > now:
                continue
            skipped = (now - anchor) // report.period
            due = anchor + skipped * report.period
            if now - due > report.grace:
                # Missed slots coalesce exactly like the legacy arithmetic.
                # An expired newest slot is consumed without invoking collect.
                self._expire_report_slot(report, due)
                continue
            candidates.append((due, report.name, report))

        if not candidates:
            return

        due, _, report = min(candidates, key=lambda item: (item[0], item[1]))

        # Call user sampling code before consuming the slot.  Any raised error
        # is deliberately propagated unchanged.
        payload = report.collect(due, now)
        if (not isinstance(payload, bytes)
                or not 1 <= len(payload) <= MAX_REPORT_PAYLOAD):
            raise ValueError(
                "collect must return a bytes object of length 1 to 4096")

        # This transaction is the acceptance point: raw bytes, key fields, and
        # the consumed schedule slot become durable together.
        self._accept_sample(report, due, due + report.period, payload)

        # If lookup confirmed an old sample without spending this tick's
        # append quota, the newly accepted sample may use that one append.
        self._append_pending_if_allowed(now)
