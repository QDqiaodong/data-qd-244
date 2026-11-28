"""Clock-driven periodic maintenance with bounded misfire handling."""
import itertools
import os
import sqlite3
from collections.abc import Mapping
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

# Bounds specific to backup media retirement.  The store layout guarantees at
# most 64 initial objects, 8 restore points, and 1 to 4096 data bytes per
# record; the retention validates what it relies on.
MAX_RETIRE_OBJECTS = 64
MAX_RETIRE_POINTS = 8
MAX_RECORD_DATA = 4096

# Bounds specific to the online backup directory and its two-phase prune.
# Mounting accepts at most 8 named points and 64 owned objects; the directory
# grants at most 8 successful appends over its lifetime, and the inter-phase
# online delta allowance spans 0 to 32768 payload bytes (booleans rejected).
MAX_ARCHIVE_POINTS = 8
MAX_ARCHIVE_OBJECTS = 64
MAX_ARCHIVE_APPENDS = 8
MAX_ONLINE_DELTA_BYTES = 32768


@dataclass(frozen=True)
class Observation:
    name: str
    due: int
    skipped: int
    ran: bool


@dataclass(frozen=True)
class PrerequisiteVersion:
    """One prerequisite's immutable, fully successful data version.

    The token handed to a dependent task carries one of these per declared
    prerequisite.  ``due`` is the prerequisite slot whose complete success
    produced the version; ``completed_at`` is the tick at which its final
    phase returned normally; ``version`` is the opaque immutable version
    identifier read from the prerequisite's versioned data source.
    """

    name: str
    due: int
    completed_at: int
    version: object


@dataclass(frozen=True)
class CompletionToken:
    """Immutable token naming one fully verified data version per prerequisite.

    Dependent maintenance callbacks receive this object instead of the plain
    legacy arguments.  It is frozen and hashable: its identity pins exactly
    one successful attempt of every prerequisite for the whole dependent
    slot, so later prerequisite attempts (success, failure, or in progress)
    can never change the version a started downstream is working from.
    """

    due: int
    started_at: int
    prerequisites: tuple  # tuple[PrerequisiteVersion]

    @property
    def prerequisite_names(self):
        return tuple(item.name for item in self.prerequisites)

    def version_of(self, name):
        for item in self.prerequisites:
            if item.name == name:
                return item.version
        raise KeyError(name)

    def completed_at_of(self, name):
        for item in self.prerequisites:
            if item.name == name:
                return item.completed_at
        raise KeyError(name)

    def due_of(self, name):
        for item in self.prerequisites:
            if item.name == name:
                return item.due
        raise KeyError(name)


@dataclass
class _Attempt:
    """The newest *actual* attempt of one maintenance task.

    State is ``"running"`` from the first phase callback until the slot ends,
    then ``"succeeded"`` (every phase returned normally and the final phase
    occupied to its endpoint) or ``"failed"`` (any callback raised).  A mere
    first-callback return, an ``Observation.ran`` flag, or an older record
    never upgrades a running attempt into a success.  Creating a new attempt
    immediately invalidates the previous one for any downstream that has not
    started yet.
    """

    due: int
    state: str  # running | succeeded | failed
    started_at: int
    completed_at: object = None
    version: object = None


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
    requires: tuple = ()
    max_age: object = None  # None means no freshness bound
    version_source: object = None
    latest_attempt: object = None


@dataclass
class _Run:
    """The slot currently owning a pool's shared maintenance workspace."""

    task_name: str
    due: int
    next_phase: int
    phase_start: int
    hold_end: int
    failed: bool = False
    token: object = None
    # (source, version) pairs retained for Route A; released exactly once,
    # after the final phase returns (or when the run is abandoned on failure).
    retained: tuple = ()
    released: bool = False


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


class BackupRetention:
    """Promised restore points migrated off a retiring backup medium.

    ``store`` is injected by the caller and provides ``keys(pool)``,
    ``get(pool, key)``, create-only ``put(pool, key, record)``, and
    ``delete(pool, key)``.  Records are ``(parent, offset, data)`` tuples: a
    ``None`` parent marks a full record (``offset == 0``), otherwise the
    parent's restored bytes are overwritten from ``offset`` with ``data``.

    Every point in ``points`` (restore point name -> logical object key) is
    pinned at registration; no points are added later.  ``restore(point)``
    returns the point's full bytes and raises ``KeyError`` for unknown or
    released points.  ``unpin(point)`` releases a promise; releasing the
    same known point twice is not an error.

    Bound to a single-phase maintenance task through
    ``Schedule.attach_backup_retirement``, the retention moves every
    still-promised chain onto the destination pool before the destructive
    cleanup callback may start.  Three quotas, measured by ``len(data)``,
    bound one migration attempt: ``peak_bytes`` caps the destination pool's
    total occupancy at any moment during migration (original objects plus
    staging), ``write_bytes`` caps the bytes written to the destination in
    one attempt (including refused puts), and ``settled_bytes`` caps the
    destination's actual occupancy when the cleanup callback starts.
    """

    def __init__(self, store, *, source, destination, points,
                 peak_bytes, write_bytes, settled_bytes):
        if not all(callable(getattr(store, method, None))
                   for method in ("keys", "get", "put", "delete")):
            raise ValueError(
                "store must provide callable keys(pool), get(pool, key), "
                "put(pool, key, record), and delete(pool, key) methods")
        if type(source) is not str or not source:
            raise ValueError("source must be a nonempty pool name")
        if type(destination) is not str or not destination:
            raise ValueError("destination must be a nonempty pool name")
        if source == destination:
            raise ValueError("source and destination must be different pools")
        if not isinstance(points, Mapping) \
                or len(points) > MAX_RETIRE_POINTS:
            raise ValueError(
                "points must map at most 8 restore point names to logical "
                "object keys")
        promised = {}
        for name, key in points.items():
            if not _valid_name(name):
                raise ValueError(
                    "restore point names must be 1 to 64 character strings")
            if type(key) is not str or not key:
                raise ValueError(
                    "logical object keys must be nonempty strings")
            promised[name] = key
        quotas = (peak_bytes, write_bytes, settled_bytes)
        if any(not _is_int(quota) or quota < 0 for quota in quotas):
            raise ValueError("migration quotas must be nonnegative integers")

        self._store = store
        self._source = source
        self._destination = destination
        self._points = promised
        self._peak_bytes = peak_bytes
        self._write_bytes = write_bytes
        self._settled_bytes = settled_bytes
        self._schedule = None

        # Committed object locations.  Staging is tracked separately during
        # an attempt and only lands here at directory commit.
        self._location = {}
        for pool in (source, destination):
            for key in store.keys(pool):
                if key in self._location:
                    raise ValueError(
                        "initial object keys must be unique across both pools")
                self._location[key] = pool
        if len(self._location) > MAX_RETIRE_OBJECTS:
            raise ValueError("at most 64 initial objects are supported")
        for key in self._location:
            self._record(key)
        for key in promised.values():
            if key not in self._location:
                raise ValueError("restore point keys must exist in a pool")
            self._chain(key)

    @property
    def source(self):
        return self._source

    @property
    def destination(self):
        return self._destination

    def restore(self, point):
        """Return the promised point's full bytes from the object store.

        Read-only: safe to call from the cleanup callback.  Unknown or
        released points raise ``KeyError``.
        """
        return self._restore_key(self._points[point])

    def unpin(self, point):
        """Release a restore point promise; unknown points are ignored."""
        if self._schedule is not None and self._schedule._running:
            raise RuntimeError("cannot alter backup promises during advance")
        self._points.pop(point, None)

    def _record(self, key):
        record = self._store.get(self._location[key], key)
        try:
            parent, offset, data = record
        except (TypeError, ValueError):
            raise ValueError(
                "records must be (parent, offset, data) tuples") from None
        if parent is not None and type(parent) is not str:
            raise ValueError("a record parent must be None or an object key")
        if not _is_int(offset) or offset < 0:
            raise ValueError("a record offset must be a nonnegative integer")
        if parent is None and offset != 0:
            raise ValueError("full records must start at offset 0")
        if not isinstance(data, (bytes, bytearray)) \
                or not 1 <= len(data) <= MAX_RECORD_DATA:
            raise ValueError("record data must be 1 to 4096 bytes")
        return parent, offset, bytes(data)

    def _chain(self, key):
        """Keys from ``key`` up to its full root record, terminal first."""
        order = []
        current = key
        while current not in order:
            if current not in self._location:
                raise ValueError("backup chains must be acyclic and complete")
            order.append(current)
            parent, _, _ = self._record(current)
            if parent is None:
                return order
            current = parent
        raise ValueError("backup chains must be acyclic and complete")

    def _chain_if_local(self, key, pool):
        """Whether ``key``'s whole chain currently resolves inside ``pool``."""
        current = key
        seen = set()
        while current not in seen:
            if self._location.get(current) != pool:
                return False
            seen.add(current)
            parent, _, _ = self._record(current)
            if parent is None:
                return True
            current = parent
        return False

    def _restore_key(self, key):
        parent, offset, data = self._record(key)
        if parent is None:
            return data
        base = self._restore_key(parent)
        return base[:offset] + data + base[offset + len(data):]

    def _fresh_key(self, point, taken):
        base = f"{point}@{self._destination}"
        candidate = base
        suffix = 0
        while candidate in self._location or candidate in taken:
            suffix += 1
            candidate = f"{base}#{suffix}"
        return candidate

    def _migrate_attempt(self):
        """Move every still-promised chain onto the destination pool.

        Returns ``True`` when a quota-compliant landing exists and the
        directory has been committed; the cleanup callback may then run.
        Returns ``False`` without consuming anything when no compliant
        landing exists or the destination refuses a write: all promises are
        kept, this attempt's staging is removed, and the migrator never
        deletes source objects.
        """
        if not self._points:
            return True
        plan = self._plan()
        if plan is None:
            return False
        created, rekeyed, obsolete = plan
        staging = []
        try:
            for key, record in created:
                self._store.put(self._destination, key, record)
                staging.append(key)
        except OSError:
            # The refused put created nothing; remove this attempt's
            # staging and leave every promise and source object untouched.
            for key in staging:
                self._store.delete(self._destination, key)
            return False
        # Directory commit: promised chains now resolve on the destination.
        for key, _record in created:
            self._location[key] = self._destination
        self._points.update(rekeyed)
        # Only after the commit may records it replaced be collected.
        for key in obsolete:
            self._store.delete(self._destination, key)
            del self._location[key]
        return True

    def _plan(self):
        """Choose a quota-compliant migration plan, or return ``None``.

        A plan is ``(created, rekeyed, obsolete)``: records to create on the
        destination pool in write order, promised points to re-key at the
        directory commit, and replaced destination records to collect after
        the commit.  Each promised point may move its missing chain records
        verbatim, land as a full mirror of its restored bytes, or graft its
        terminal delta onto an existing destination object whose restored
        bytes equal the original parent's.
        """
        promised = self._points
        dest = self._destination
        location = self._location

        chains = {name: self._chain(key) for name, key in promised.items()}
        records = {}

        def record_of(key):
            record = records.get(key)
            if record is None:
                record = records[key] = self._record(key)
            return record

        for chain in chains.values():
            for key in chain:
                record_of(key)

        dest_keys = [key for key, pool in location.items() if pool == dest]
        occupancy = sum(len(record_of(key)[2]) for key in dest_keys)
        restored = {name: self._restore_key(key)
                    for name, key in promised.items()}

        # Graft parents: destination objects whose whole chain already
        # resolves inside the destination pool, indexed by restored bytes.
        dest_restored = {}
        for key in dest_keys:
            if self._chain_if_local(key, dest):
                dest_restored.setdefault(self._restore_key(key), key)

        names = list(promised)
        option_sets = []
        for name in names:
            chain = chains[name]
            options = ["move"]
            if any(location[key] != dest for key in chain):
                options.append("mirror")
                parent = records[chain[0]][0]
                if parent is not None:
                    graft = dest_restored.get(self._restore_key(parent))
                    if graft is not None:
                        options.append(("graft", graft))
            option_sets.append(options)

        best = None
        for combo in itertools.product(
                *(range(len(options)) for options in option_sets)):
            plan = self._evaluate_plan(
                combo, names, option_sets, chains, records, record_of,
                restored, occupancy)
            if plan is not None and (best is None or plan[0] < best[0]):
                best = plan
        if best is None:
            return None

        _, created, _, obsolete = best
        concrete = []
        rekeyed = {}
        taken = set()
        for key, record in created:
            if type(key) is tuple:  # ("@", point) placeholder for a new key
                fresh = self._fresh_key(key[1], taken)
                taken.add(fresh)
                concrete.append((fresh, record))
                rekeyed[key[1]] = fresh
            else:
                concrete.append((key, record))
        return concrete, rekeyed, obsolete

    def _evaluate_plan(self, combo, names, option_sets, chains, records,
                       record_of, restored, occupancy):
        """Score one option combination; ``None`` when it breaks a quota."""
        dest = self._destination
        created = []       # (key, record); re-keyed terminals use ("@", name)
        created_map = {}
        terminals = {}
        writes = 0
        for name, options, choice in zip(names, option_sets, combo):
            option = options[choice]
            chain = chains[name]
            if option == "move":
                terminals[name] = chain[0]
                for key in reversed(chain):  # root records first
                    if self._location[key] == dest or key in created_map:
                        continue
                    record = records[key]
                    created_map[key] = record
                    created.append((key, record))
                    writes += len(record[2])
            elif option == "mirror":
                marker = ("@", name)
                terminals[name] = marker
                record = (None, 0, restored[name])
                created_map[marker] = record
                created.append((marker, record))
                writes += len(record[2])
            else:  # ("graft", parent_key): original delta, equivalent parent
                marker = ("@", name)
                terminals[name] = marker
                _parent, offset, data = records[chain[0]]
                record = (option[1], offset, data)
                created_map[marker] = record
                created.append((marker, record))
                writes += len(record[2])

        # Keys reachable from the promised terminals after the directory
        # commit; replaced destination records outside this set are garbage.
        reachable = set()
        stack = list(terminals.values())
        while stack:
            key = stack.pop()
            if key in reachable:
                continue
            reachable.add(key)
            record = created_map.get(key)
            if record is None:
                record = record_of(key)
            if record[0] is not None:
                stack.append(record[0])

        obsolete = []
        collected = 0
        for name, options, choice in zip(names, option_sets, combo):
            if options[choice] == "move":
                continue
            old = chains[name][0]
            if old in obsolete or old in reachable:
                continue
            if self._location[old] != dest:
                continue  # the migrator never deletes source objects
            obsolete.append(old)
            collected += len(record_of(old)[2])

        peak = occupancy + writes
        settled = occupancy + writes - collected
        if (writes > self._write_bytes or peak > self._peak_bytes
                or settled > self._settled_bytes):
            return None
        return (writes, len(created)), created, terminals, obsolete


class BackupArchive:
    """An online directory of append-only restore points on one storage pool.

    The directory owns the whole ``pool`` of the injected ``store`` and uses
    the existing ``keys/get/put/delete`` interface with the same
    ``(parent, offset, data)`` record format: a ``None`` parent marks a full
    record (``offset == 0``), otherwise the parent's restored bytes are
    overwritten from ``offset`` with ``data``.  Existing objects are read-only
    and never overwritten; every new record gets a fresh physical key.

    Mounting takes at most 8 named points and 64 owned objects, all of them on
    legal, acyclic, fully present chains.  Foreground appends publish at most
    eight further points over the directory's lifetime.  Reads walk the real
    on-disk parent chain, so readers can restore either through ``restore`` or
    from a physical head key alone, without any in-memory alias or cache.

    A prune attached through ``Schedule.attach_archive_prune`` reclaims an old
    root that descendants still depend on, without taking the still-serving
    disk offline and without ever replacing a public head before success.
    """

    def __init__(self, store, *, pool, points):
        if not all(callable(getattr(store, method, None))
                   for method in ("keys", "get", "put", "delete")):
            raise ValueError(
                "store must provide callable keys(pool), get(pool, key), "
                "put(pool, key, record), and delete(pool, key) methods")
        if type(pool) is not str or not pool:
            raise ValueError("pool must be a nonempty pool name")
        if not isinstance(points, Mapping):
            raise ValueError("points must map backup names to physical head keys")
        if not 1 <= len(points) <= MAX_ARCHIVE_POINTS:
            raise ValueError("the directory accepts 1 to 8 named points")

        self._store = store
        self._pool = pool
        self._heads = {}
        self._used_names = set()
        self._success_appends = 0
        self._in_callback = False
        self._prune = None
        # Physical object key -> (parent, offset, data) for every object this
        # directory currently knows about in its owned pool.
        self._objects = {}
        # Keys that were produced by a successful foreground ``append``.
        self._appended = set()

        for name, key in points.items():
            if not _valid_name(name):
                raise ValueError("backup names must be 1 to 64 character strings")
            if name in self._used_names:
                raise ValueError("backup names must be unique")
            if type(key) is not str or not key:
                raise ValueError("physical head keys must be nonempty strings")
            self._used_names.add(name)
            self._heads[name] = key

        for key in store.keys(pool):
            if key in self._objects:
                raise ValueError("store.keys must not report duplicate keys")
            self._objects[key] = self._read_record(key)
        if len(self._objects) > MAX_ARCHIVE_OBJECTS:
            raise ValueError("at most 64 initial objects are supported")

        for key in self._heads.values():
            if key not in self._objects:
                raise ValueError("backup head keys must exist in the pool")
            self._chain_keys(key)

    # -- read-only introspection ------------------------------------------------

    @property
    def pool(self):
        return self._pool

    def head_of(self, name):
        """Return the physical head key currently readable for ``name``.

        The published head never changes while a prune is in progress; after a
        successful prune readers must call this again rather than reuse an
        earlier head key.  Unknown or released names raise ``KeyError``.
        """
        if type(name) is not str or name not in self._heads:
            raise KeyError(name)
        return self._heads[name]

    def restore(self, name):
        """Restore the named point's full bytes by walking the on-disk chain."""
        return self._restore_disk(self.head_of(name))

    # -- foreground mutation ----------------------------------------------------

    def append(self, name, *, parent, offset, data):
        """Append one delta under the currently named point ``parent``.

        Returns ``True`` only after the single new record is durably written
        and the new name becomes readable.  Capacity exhaustion, an exhausted
        inter-phase online delta allowance, or an ``OSError`` from ``put``
        return ``False`` without publishing the name or spending the
        successful-append allowance, so the request may be retried.  Invalid
        arguments, duplicate names, or out-of-bounds records raise
        ``ValueError``; an unknown or released parent raises ``KeyError``.
        """
        if self._in_callback:
            raise RuntimeError("cannot append backups during a maintenance callback")
        if not _valid_name(name):
            raise ValueError("backup names must be 1 to 64 character strings")
        if name in self._used_names:
            raise ValueError("a successfully used backup name cannot be reused")
        if type(parent) is not str or parent not in self._heads:
            raise KeyError(parent)
        if not _is_int(offset) or offset < 0:
            raise ValueError("a record offset must be a nonnegative integer")
        if not isinstance(data, (bytes, bytearray)) \
                or not 1 <= len(data) <= MAX_RECORD_DATA:
            raise ValueError("record data must be 1 to 4096 bytes")

        parent_bytes = self._restore_disk(self._heads[parent])
        if offset + len(data) > len(parent_bytes):
            raise ValueError("the delta must stay inside the parent's bytes")
        if len(self._heads) >= MAX_ARCHIVE_POINTS:
            return False
        if self._success_appends >= MAX_ARCHIVE_APPENDS:
            return False
        prune = self._prune
        if prune is not None and prune.window_open and not prune.done:
            if prune.online_used + len(data) > prune.online_delta_bytes:
                return False

        key = self._fresh_key()
        record = (self._heads[parent], offset, bytes(data))
        try:
            self._store.put(self._pool, key, record)
        except OSError:
            # A refused put created nothing; the name stays unpublished and no
            # allowance (successful appends or online delta) is spent.
            return False

        self._objects[key] = record
        self._appended.add(key)
        self._heads[name] = key
        self._used_names.add(name)
        self._success_appends += 1
        if prune is not None and prune.window_open and not prune.done:
            prune.online_used += len(data)
        return True

    def release(self, name):
        """Drop the name without deleting records a descendant may still use.

        A released name can no longer be read, released again, or used as an
        append parent.  Unknown or already released names raise ``KeyError``.
        Releasing a name never refunds the inter-phase online delta allowance.
        """
        if self._in_callback:
            raise RuntimeError("cannot release backups during a maintenance callback")
        if type(name) is not str or name not in self._heads:
            raise KeyError(name)
        del self._heads[name]

    # -- hooks driven only by the bound Schedule --------------------------------

    def _enter_callback(self):
        self._in_callback = True

    def _exit_callback(self):
        self._in_callback = False

    def _bind_prune(self, binding):
        self._prune = binding

    def _chain_contains(self, key, target):
        return target in self._chain_keys(key)

    def _read_record(self, key):
        record = self._store.get(self._pool, key)
        try:
            parent, offset, data = record
        except (TypeError, ValueError):
            raise ValueError(
                "records must be (parent, offset, data) tuples") from None
        if parent is not None and type(parent) is not str:
            raise ValueError("a record parent must be None or an object key")
        if not _is_int(offset) or offset < 0:
            raise ValueError("a record offset must be a nonnegative integer")
        if parent is None and offset != 0:
            raise ValueError("full records must start at offset 0")
        if not isinstance(data, (bytes, bytearray)) \
                or not 1 <= len(data) <= MAX_RECORD_DATA:
            raise ValueError("record data must be 1 to 4096 bytes")
        return parent, offset, bytes(data)

    def _chain_keys(self, key):
        """Terminal-first keys from ``key`` up to its full root record."""
        order = []
        current = key
        while current not in order:
            if current not in self._objects:
                raise ValueError("backup chains must be acyclic and complete")
            order.append(current)
            parent, _, _ = self._objects[current]
            if parent is None:
                return order
            current = parent
        raise ValueError("backup chains must be acyclic and complete")

    def _restore_disk(self, key):
        """Restore full bytes for a physical key straight from the store.

        Every link is read through ``store.get`` rather than an in-memory
        alias, so an independent reader holding only the head key can follow
        the physical parent chain itself and reach identical bytes.
        """
        order = []
        current = key
        seen = set()
        while current not in seen:
            parent, _offset, _data = self._read_record(current)
            order.append(current)
            seen.add(current)
            if parent is None:
                break
            current = parent
        else:
            raise ValueError("backup chains must be acyclic and complete")

        restored = None
        for chain_key in reversed(order):
            _parent, offset, data = self._read_record(chain_key)
            if restored is None:
                restored = data
            else:
                restored = restored[:offset] + data \
                    + restored[offset + len(data):]
        return restored

    def _fresh_key(self):
        suffix = 0
        candidate = "obj-0"
        while candidate in self._objects:
            suffix += 1
            candidate = f"obj-{suffix}"
        return candidate

    def _fresh_prune_key(self, label):
        base = f"prune/{label}"
        candidate = base
        suffix = 0
        while candidate in self._objects:
            suffix += 1
            candidate = f"{base}#{suffix}"
        return candidate

    def _maintenance_put(self, key, record, budget):
        """Issue one maintenance write, counting failed puts against budget.

        A write that would exceed the remaining allowance raises ``OSError``
        without touching the store; a store-level refusal propagates the same
        way.  Either way the caller aborts the attempt and retains no object.
        """
        size = len(record[2])
        if size > budget:
            raise OSError("maintenance write would exceed the phase quota")
        self._store.put(self._pool, key, record)
        return size

    def prune_prepare(self, old_root):
        """Phase 0: stage full mirrors for named points still on the old root.

        Public heads and the old branch are never touched here.  The write
        allowance for this attempt is the number of depending named points
        multiplied by the old root's full byte length, which exactly bounds the
        chosen mirror layout.  Returns ``False`` (without running any user
        callback or consuming the slot) when a maintenance ``put`` raises
        ``OSError``; useful staging from earlier attempts is retained.
        """
        prune = self._prune
        root_length = len(self._restore_disk(old_root))
        depending = [(name, key) for name, key in self._heads.items()
                     if self._chain_contains(key, old_root)]
        budget = root_length * len(depending)
        prune.prepared_heads = tuple(key for _name, key in depending)
        staging = dict(prune.useful_staging or {})
        try:
            for _name, key in depending:
                if key in staging:
                    continue
                mirror = (None, 0, self._restore_disk(key))
                fresh = self._fresh_prune_key(f"stage-{len(staging)}")
                budget -= self._maintenance_put(fresh, mirror, budget)
                self._objects[fresh] = mirror
                staging[key] = fresh
        except OSError:
            # Keep every staged mirror that did land: it is still byte-exact
            # because no public head changes before the prune commits.
            prune.useful_staging = staging
            return False
        prune.useful_staging = staging
        return True

    def prune_finalize(self, online_delta_bytes):
        """Phase 1: move every surviving chain off the old root and reclaim it.

        The phase write allowance is exactly ``online_delta_bytes`` and never
        carries phase-0 leftovers.  Staged full mirrors absorb the points that
        were named in phase 0; the only new writes graft records appended
        during the online window, whose total payload cannot exceed that same
        allowance.  All obsolete objects (the old root, its dead branch and
        useless staging) are physically deleted before the directory commits,
        so a failed delete leaves every public head and the old root intact.
        Returns ``False`` without running the user callback when a maintenance
        ``put`` or the old-root deletion raises ``OSError``.
        """
        prune = self._prune
        budget = online_delta_bytes
        staging = dict(prune.useful_staging or {})
        rekey = dict(prune.rekey or {})
        grafts = dict(prune.persisted_grafts or {})

        # Staged mirrors are valid replacement parents for every head that was
        # named when phase 0 prepared, including heads released since then.
        for old_key, mirror_key in staging.items():
            rekey.setdefault(old_key, mirror_key)

        # Re-graft every appended record whose chain still crosses the old
        # root, walking rootward so the new parent is already known.
        try:
            for head_key in list(self._heads.values()):
                if not self._chain_contains(head_key, prune.old_root):
                    continue
                for key in reversed(self._chain_keys(head_key)):
                    if key not in self._appended or key in rekey:
                        continue
                    parent, offset, data = self._objects[key]
                    new_parent = rekey.get(parent, parent)
                    if new_parent == parent:
                        continue
                    fresh = self._fresh_prune_key(f"graft-{len(grafts)}")
                    record = (new_parent, offset, data)
                    budget -= self._maintenance_put(fresh, record, budget)
                    self._objects[fresh] = record
                    grafts[fresh] = record
                    rekey[key] = fresh
        except OSError:
            # Persist the useful grafts: their chains stay readable and they
            # cut the next attempt's required writes, still within its budget.
            prune.persisted_grafts = grafts
            prune.rekey = rekey
            prune.useful_staging = staging
            return False

        new_heads = {}
        for name, key in self._heads.items():
            new_heads[name] = rekey.get(key, key)

        # No surviving physical chain may still pass through the old root.
        for key in new_heads.values():
            if self._chain_contains(key, prune.old_root):
                prune.persisted_grafts = grafts
                prune.rekey = rekey
                prune.useful_staging = staging
                return False

        reachable = set()
        stack = list(new_heads.values())
        while stack:
            key = stack.pop()
            if key in reachable:
                continue
            reachable.add(key)
            parent, _offset, _data = self._objects[key]
            if parent is not None:
                stack.append(parent)

        obsolete = [key for key in self._objects if key not in reachable]
        try:
            # The old root is deleted before the directory commits, and before
            # the other obsolete objects, so its failure is observable with all
            # heads and restores unchanged and a retry is still possible.
            if prune.old_root in obsolete:
                self._store.delete(self._pool, prune.old_root)
                obsolete.remove(prune.old_root)
            for key in obsolete:
                self._store.delete(self._pool, key)
        except OSError:
            prune.persisted_grafts = grafts
            prune.rekey = rekey
            prune.useful_staging = staging
            return False

        # Directory commit: only now do public heads change.
        for key in obsolete:
            self._objects.pop(key, None)
        self._objects.pop(prune.old_root, None)
        for old_key in rekey:
            self._objects.pop(old_key, None)
            if old_key in self._appended:
                self._appended.discard(old_key)
                self._appended.add(rekey[old_key])
        self._heads = new_heads
        prune.done = True
        prune.window_open = False
        prune.useful_staging = {}
        prune.persisted_grafts = {}
        prune.rekey = {}
        return True


@dataclass
class _PruneBinding:
    """The single in-process two-phase prune bound to one ``BackupArchive``."""

    task_name: str
    old_root: str
    online_delta_bytes: int
    schedule: object
    # Named heads depending on the old root, snapshotted for one phase-0 prep
    # attempt.  ``useful_staging`` maps an old head key to its staged full
    # mirror and survives aborted attempts until the prune commits.
    prepared_heads: tuple = ()
    useful_staging: dict = None
    # Graft records (parent, offset, data) already created by an aborted
    # phase-1 attempt, keyed by the new physical key.
    persisted_grafts: dict = None
    # Maps an old physical key to the replacement its descendants must use.
    rekey: dict = None
    # The online delta window opens when the phase-0 callback returns normally
    # and closes when the prune succeeds or the owning slot fails.
    window_open: bool = False
    online_used: int = 0
    done: bool = False


class Schedule:
    """Coalesce missed slots, then check the newest slot's execution deadline."""

    def __init__(self, report_db=None, report_agent=None, receiver=None):
        self._jobs = {}
        self._maintenance = {}
        self._reports = {}
        self._repairs = {}
        self._repair_order = []
        self._pools = {}
        self._retirement = None
        self._archive_prune = None
        self._maintenance_sealed = False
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

    def add_maintenance(self, name, *, first, period, grace, pool, durations,
                        action, requires=(), max_age=None):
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

        # Dependency declarations are checked for local consistency here; the
        # whole graph is closed and cycle-checked once, before the first
        # advance, so unknown prerequisites and eventually cyclic graphs are
        # both refused before any callback can run.
        if not isinstance(requires, (list, tuple)):
            raise ValueError("requires must be a list or tuple of task names")
        registered_requires = tuple(requires)
        if len(set(registered_requires)) != len(registered_requires):
            raise ValueError("requires must list unique prerequisite names")
        if any(type(prereq) is not str or not prereq
               for prereq in registered_requires):
            raise ValueError("requires must contain nonempty task name strings")
        if name in registered_requires:
            raise ValueError("a maintenance task cannot require itself")
        if any(prereq not in self._maintenance
               for prereq in registered_requires):
            raise ValueError("requires names an unregistered maintenance task")
        if self._maintenance_sealed:
            # The graph was already closed once; a late edge must keep every
            # contract that the initial closure enforced.
            for prereq in registered_requires:
                if self._maintenance[prereq].version_source is None:
                    raise ValueError(
                        f"prerequisite {prereq!r} has no attached version source")
            self._assert_acyclic(name)

        if max_age is not None:
            if not registered_requires:
                raise ValueError("max_age is only meaningful with requires")
            if not _is_int(max_age) or not 0 <= max_age <= MAX_PLANNED_TICK:
                raise ValueError(
                    "max_age must be a non-boolean integer from 0 to 10^12")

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
            requires=registered_requires,
            max_age=max_age,
        )
        self._maintenance[name] = task
        if pool not in self._pools:
            self._pools[pool] = _Pool()

    def attach_version_source(self, name, source):
        """Bind the versioned, immutable data source of a maintenance task.

        A task that is named by another task's ``requires`` must expose its
        verified data versions through a source providing
        ``current_version()``, ``read(version)``, ``retain(version)`` and
        ``release(version)``.  Route A retains the exact successful version
        for the whole dependent slot and releases it only after the slot's
        final phase returns, so retained versions must remain readable and
        cannot be cleaned up early.
        """
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")
        if type(name) is not str or name not in self._maintenance:
            raise ValueError("unknown maintenance task")
        if not all(callable(getattr(source, method, None)) for method in
                   ("current_version", "read", "retain", "release")):
            raise ValueError(
                "version source must provide callable current_version(), "
                "read(version), retain(version), and release(version)")
        task = self._maintenance[name]
        if task.version_source is not None:
            raise ValueError("the maintenance task already has a version source")
        task.version_source = source

    def _seal_maintenance_graph(self):
        """Close the dependency graph before the first advance runs callbacks.

        Every prerequisite must be registered, every prerequisite must expose
        a versioned source, and the graph must be acyclic.  Declarations made
        after this point are locally validated the same way; the acyclic
        guarantee is re-checked on every new edge before it is accepted.
        """
        if self._maintenance_sealed:
            return
        for task in self._maintenance.values():
            for prereq in task.requires:
                if prereq not in self._maintenance:
                    raise ValueError(
                        f"task {task.name!r} requires unknown task {prereq!r}")
                if self._maintenance[prereq].version_source is None:
                    raise ValueError(
                        f"prerequisite {prereq!r} has no attached version source")
            self._assert_acyclic(task.name)
        self._maintenance_sealed = True

    def _assert_acyclic(self, start):
        """Iterative DFS refusing any reachable dependency cycle."""
        visiting = set()
        visited = set()
        stack = [(start, 0)]
        while stack:
            node, index = stack[-1]
            task = self._maintenance.get(node)
            edges = task.requires if task is not None else ()
            if index == 0:
                if node in visiting:
                    raise ValueError("maintenance dependency graph has a cycle")
                if node in visited:
                    stack.pop()
                    continue
                visiting.add(node)
            if index < len(edges):
                stack[-1] = (node, index + 1)
                stack.append((edges[index], 0))
            else:
                visiting.discard(node)
                visited.add(node)
                stack.pop()

    def attach_backup_retirement(self, name, retention):
        """Bind a backup media retirement to a single-phase maintenance task.

        The task must be registered with ``add_maintenance`` on the
        retention's source pool.  At most one retirement may be bound per
        schedule; without a binding every interface keeps its original
        contract.
        """
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")
        if not isinstance(retention, BackupRetention):
            raise ValueError("retention must be a BackupRetention")
        if type(name) is not str or name not in self._maintenance:
            raise ValueError("unknown maintenance task")
        task = self._maintenance[name]
        if task.pool != retention.source:
            raise ValueError("the task's pool must be the retention source")
        if len(task.durations) != 1:
            raise ValueError("backup retirement requires a single-phase task")
        if self._retirement is not None:
            raise ValueError("at most one backup retirement per schedule")
        if retention._schedule is not None:
            raise ValueError("retention is already bound to a schedule")
        self._retirement = (name, retention)
        retention._schedule = self

    def attach_archive_prune(self, name, archive, *, old_root, online_delta_bytes):
        """Bind one two-phase old-root reclamation to an online backup archive.

        The named maintenance task must be registered on the archive's pool,
        declare exactly two phases, and have no prerequisite.  One schedule and
        one archive each bind at most one prune, and the pool cannot already
        host a backup-media retirement.  ``old_root`` is a complete record that
        remains on the disk but has no named head at binding time, while it may
        still be an ancestor of descendants.  Binding errors raise
        ``ValueError``; archive mutation inside maintenance callbacks raises
        ``RuntimeError``.
        """
        if self._running:
            raise RuntimeError("cannot alter a schedule during advance")
        if not isinstance(archive, BackupArchive):
            raise ValueError("archive must be a BackupArchive")
        if type(name) is not str or name not in self._maintenance:
            raise ValueError("unknown maintenance task")
        task = self._maintenance[name]
        if task.pool != archive.pool:
            raise ValueError("the task's pool must be the archive pool")
        if task.requires:
            raise ValueError("an archive prune task must have no prerequisites")
        if len(task.durations) != 2:
            raise ValueError("an archive prune requires a two-phase task")
        if not _is_int(online_delta_bytes) \
                or not 0 <= online_delta_bytes <= MAX_ONLINE_DELTA_BYTES:
            raise ValueError(
                "online_delta_bytes must be a non-boolean integer from 0 to 32768")
        if self._archive_prune is not None:
            raise ValueError("at most one archive prune per schedule")
        if self._retirement is not None \
                and self._retirement[1].source == task.pool:
            raise ValueError(
                "the pool already hosts a backup media retirement")
        if archive._prune is not None:
            raise ValueError("the archive is already bound to a prune")
        if type(old_root) is not str or not old_root \
                or old_root not in archive._objects:
            raise ValueError("old_root must name an object present in the pool")
        parent, offset, _data = archive._objects[old_root]
        if parent is not None or offset != 0:
            raise ValueError("old_root must be a complete root record")
        if old_root in archive._heads.values():
            raise ValueError(
                "old_root must have no named backup head at binding time")

        binding = _PruneBinding(
            task_name=name,
            old_root=old_root,
            online_delta_bytes=online_delta_bytes,
            schedule=self,
            useful_staging={},
            persisted_grafts={},
            rekey={},
        )
        self._archive_prune = (name, archive, binding)
        archive._bind_prune(binding)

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

    def _release_run_retentions(self, run):
        """Release every retained prerequisite version, exactly once.

        Route A keeps the immutable versions pinned for the whole dependent
        slot; the pin is dropped only after the final phase callback (or when
        the run is abandoned because a phase failed).  Nothing is released
        twice, and an in-progress slot never loses its pinned version.
        """
        if run.released or not run.retained:
            run.released = True
            return
        for source, version in run.retained:
            source.release(version)
        run.retained = ()
        run.released = True

    def _prerequisite_ready(self, task, now):
        """Whether every prerequisite authorizes starting a new slot now.

        Authorization requires the prerequisite's newest *actual* attempt to
        be a complete success -- all phase callbacks returned normally and
        the final phase occupied to its endpoint -- still fresh under
        ``max_age``.  A running or failed attempt, or a newer attempt started
        after the last success, authorizes nothing; an old success alone
        (for example a first-callback return) is never enough.
        """
        for prereq_name in task.requires:
            prereq = self._maintenance[prereq_name]
            attempt = prereq.latest_attempt
            if attempt is None or attempt.state != "succeeded":
                return False
            if task.max_age is not None \
                    and now - attempt.completed_at > task.max_age:
                return False
        return True

    def _build_token(self, task, due, now):
        """Pin one immutable successful version per prerequisite (Route A).

        Each prerequisite's complete success is snapshotted into a frozen
        ``CompletionToken`` and its version retained on the versioned source
        for the entire dependent slot.  Later prerequisite attempts, source
        cleanups, or failures cannot alter the token or free the retained
        version before this slot's final phase ends.
        """
        entries = []
        retained = []
        try:
            for prereq_name in task.requires:
                prereq = self._maintenance[prereq_name]
                attempt = prereq.latest_attempt
                if attempt is None or attempt.state != "succeeded" \
                        or (task.max_age is not None
                            and now - attempt.completed_at > task.max_age):
                    raise RuntimeError(
                        f"prerequisite {prereq_name!r} is not ready")
                source = prereq.version_source
                version = attempt.version
                source.retain(version)
                retained.append((source, version))
                entries.append(PrerequisiteVersion(
                    name=prereq_name,
                    due=attempt.due,
                    completed_at=attempt.completed_at,
                    version=version,
                ))
        except BaseException:
            # A refused retain must leave no partial pins behind and must not
            # consume the candidate slot; the caller re-evaluates later.
            for source, version in retained:
                source.release(version)
            raise
        token = CompletionToken(due=due, started_at=now,
                                prerequisites=tuple(entries))
        return token, tuple(retained)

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
        # Dependency declarations must form a closed, acyclic graph before the
        # first advance can invoke any callback.
        self._seal_maintenance_graph()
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
                # Route A: the pinned prerequisite versions outlive neither a
                # failed slot nor a fully completed one.
                self._release_run_retentions(run)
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
                # Unready prerequisites hold the slot without consuming it:
                # no callback runs, no grace budget is spent, and unrelated
                # tasks (including other pools) advance exactly as before.
                if task.requires and not self._prerequisite_ready(task, now):
                    continue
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
                # Re-check prerequisites at execution time: an earlier
                # same-tick item may have started a new prerequisite attempt
                # that invalidated the success this slot was eligible under.
                # The blocked slot is not consumed and keeps its grace budget.
                if task.requires and not self._prerequisite_ready(task, now):
                    continue

                # A bound backup retirement must land every still-promised
                # restore point on the destination pool before the
                # destructive callback may start.  A failed attempt neither
                # consumes the slot nor runs the callback; later advances
                # re-evaluate under the usual slot and grace rules.
                retirement = self._retirement
                if retirement is not None and retirement[0] == name \
                        and not retirement[1]._migrate_attempt():
                    continue

                # A bound online prune may perform its phase-0 preparation I/O
                # only once the original schedule actually lets this phase
                # start.  A preparation failure runs no user callback, does not
                # consume the slot, and leaves the old root and every head
                # untouched; useful staging stays on disk for the retry.
                prune = self._archive_prune
                if prune is not None and prune[0] == name:
                    _prune_name, archive, binding = prune
                    if not binding.done \
                            and not archive.prune_prepare(binding.old_root):
                        continue

                # Route A: freeze one successful prerequisite version per
                # dependency and retain the underlying data before anything
                # is consumed.  Refusal raises, leaves no partial pin, and
                # does not consume the slot.
                token = None
                retained = ()
                if task.requires:
                    token, retained = self._build_token(task, due, now)

                # Consume the slot before invoking user code.  A raised
                # callback is therefore never retried by a same-tick
                # re-advance.
                task.next_due = due + task.period
                # Starting a new attempt immediately invalidates any older
                # success for downstream tasks that have not started yet.
                attempt = _Attempt(due=due, state="running", started_at=now)
                task.latest_attempt = attempt
                run = _Run(
                    task_name=name,
                    due=due,
                    next_phase=1,
                    phase_start=now,
                    hold_end=now + task.durations[0],
                    token=token,
                    retained=retained,
                )
                pool_state.run = run
                try:
                    if prune is not None and prune[0] == name:
                        archive._enter_callback()
                    if token is not None:
                        task.action(due, 0, now, token)
                    else:
                        task.action(due, 0, now)
                except BaseException:
                    if prune is not None and prune[0] == name:
                        archive._exit_callback()
                        # A failed user callback ends the slot by the original
                        # contract: the online window never opens (or closes at
                        # once), and successful foreground appends are not
                        # rolled back.
                        binding.window_open = False
                    run.failed = True
                    attempt.state = "failed"
                    # A failed slot may keep using the pool until its hold
                    # endpoint, but it never publishes, so the pinned
                    # versions are released immediately.
                    self._release_run_retentions(run)
                    raise
                else:
                    if prune is not None and prune[0] == name:
                        archive._exit_callback()
                        # From the phase-0 callback's normal return until the
                        # prune succeeds (or the slot fails), compliant
                        # foreground appends stay available under the bound
                        # inter-phase online delta allowance.
                        if not binding.done:
                            binding.window_open = True
                self._finish_phase_if_complete(task, run, attempt, now)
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

                # The prune's phase-1 reclamation must fully finish before the
                # original phase callback starts.  Each attempt gets a fresh
                # online_delta_bytes allowance with nothing carried over; on an
                # I/O failure no callback runs, the started phase does not
                # advance, and the slot stays available for a later tick.
                prune = self._archive_prune
                prune_active = (prune is not None
                                and prune[0] == run.task_name
                                and not prune[2].done)
                if prune_active and not prune[1].prune_finalize(
                        prune[2].online_delta_bytes):
                    continue

                # Reserve the phase's full declared half-open occupancy
                # before user code runs, including when it raises.
                run.phase_start = now
                run.hold_end = now + task.durations[phase]
                run.next_phase = phase + 1
                attempt = task.latest_attempt
                try:
                    if prune_active:
                        prune[1]._enter_callback()
                    if run.token is not None:
                        task.action(run.due, phase, now, run.token)
                    else:
                        task.action(run.due, phase, now)
                except BaseException:
                    if prune_active:
                        prune[1]._exit_callback()
                        prune[2].window_open = False
                    run.failed = True
                    if attempt is not None:
                        attempt.state = "failed"
                    self._release_run_retentions(run)
                    raise
                else:
                    if prune_active:
                        prune[1]._exit_callback()
                self._finish_phase_if_complete(task, run, attempt, now)

        # Reports are a separate promise: sampling accepts one durable
        # sample, while receiver confirmation releases its delivery slot.
        self._process_reports(now)
        return outputs

    def _finish_phase_if_complete(self, task, run, attempt, now):
        """Record complete success only when the final phase has run to its end.

        A first-phase return or an ``Observation.ran`` flag is not a complete
        success: the attempt stays ``running`` until every phase callback has
        returned normally and the final phase's declared occupancy reaches its
        endpoint.  At that point the producing task's verified version is
        snapshotted from its (frozen) versioned source.  Dependent slots keep
        their Route A pins until their own final phase finishes.
        """
        if run.next_phase < len(task.durations):
            return
        if run.failed or attempt is None:
            return
        version = None
        if task.version_source is not None:
            version = task.version_source.current_version()
        attempt.state = "succeeded"
        attempt.completed_at = now
        attempt.version = version
        # Route A: the slot has published its single complete result from the
        # frozen token, so the pinned versions are released at completion.
        # The run object may still occupy the pool until its hold endpoint,
        # but no longer holds any source versions.
        self._release_run_retentions(run)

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
