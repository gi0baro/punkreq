"""The connection pool: punkreq's owner-layer composition of the pooling
concepts httpunk mirrors from hyper-util's modern `client::pool` — plus the
policy that upstream deliberately leaves to the owner.

Concept mapping (hyper-util `client/pool/*.rs` ≡ `httpunk.util.pool` ≡ here):

* `Map` (per-key inner pools)        ≡ `_hosts: dict[Origin, _HostState]`
  (punkreq prunes empty entries eagerly — `_prune_locked` — where upstream
  keeps them until `clear()`; only the cached `mode` hint is lost).
* `Singleton` (one shared h2 conn; Empty → Making → Made, waiter coalescing)
  ≡ `_HostState.shared` + `.dialing` + `.mode`. Waiters re-attempt internally
  instead of surfacing `Canceled` — the same retry-by-calling-again
  semantics. A closed shared conn is ditched and redialed at checkout
  (`Singled::poll_ready` reset, as httpunk's `Singleton` does), and closed
  once the streams still checked out on it are released
  (`_HostState.draining`): after a GOAWAY the peer is still serving them.
* `Cache` (idle set, drop-returns-to-cache) ≡ `_HostState.idle` + `release()`.
  The park check (`discard or closed or busy`) matches httpunk's `_Lease`:
  `closed` mirrors `Cached::poll_ready`-sets-`is_closed` + `Drop` skipping
  the put; `busy` is the runtime-forced extra httpunk also adds; closing on
  a failed exchange instead of re-parking is httpunk's choice too. Like
  httpunk's `Cache`, there is no checkout-vs-connect race: an empty idle
  set dials directly.

Policy layered on top (owner-owned, per the modern pool's design — its only
culling surface is `Cache::retain(predicate)`, everything else is the
owner's job): `keepalive_expiry` and `max_keepalive_connections` (reqwest's
`pool_idle_timeout` / `pool_max_idle_per_host` semantics), pool/connect
timeouts, the `reused` nack-retry signal, and `max_connections`.

`max_connections` has NO analogue anywhere in the reference chain — neither
reqwest nor hyper-util bounds total connections, and in reqwest an idle
connection structurally cannot gate new work (checkout never waits for
capacity). So when the cap is engaged, idle capacity is treated as
reclaimable (`_reclaim_capacity_locked`: stale purge, then LRU across idle
h1 conns and zero-lease shared h2 conns) and a request waits only while
every counted connection is genuinely in flight. The h2 stream-lease
bookkeeping (`_Shared.leases`) exists to write that retain predicate, to
apply `keepalive_expiry` to a shared connection, which expires only with no
stream in flight, and to keep a ditched connection open (and counted) until
its last stream is released: upstream's `Singleton` exposes no idleness, by
design (RFC 9113 §9.1 — one h2 connection per host — is the `Singleton`'s
own rationale)."""

from __future__ import annotations

import contextlib
import threading
import typing

from httpunk.h2.client import H2Connection

from ._config import DEFAULT_LIMITS, Limits
from ._connect import Origin
from ._exceptions import ConnectTimeout, PoolTimeout


__all__ = ["ConnectionPool"]


def _is_multiplexed(conn: typing.Any) -> bool:
    flag = getattr(conn, "multiplexed", None)
    if flag is not None:
        return bool(flag)
    return isinstance(conn, H2Connection)


class _Shared:
    __slots__ = ("conn", "leases", "idle_since")

    def __init__(self, conn, now):
        self.conn = conn
        # Streams checked out on `conn` (owner-side bookkeeping; httpunk's
        # H2Connection exposes no idleness, matching upstream `Singleton`).
        # The dialer holds the first one.
        self.leases = 1
        # LRU key and `keepalive_expiry` clock; meaningful only while leases == 0
        self.idle_since = now


class _HostState:
    __slots__ = ("mode", "shared", "draining", "idle", "dialing", "leased")

    def __init__(self) -> None:
        self.mode: str | None = None  # None (unknown) | "h1" | "h2"
        self.shared: typing.Any = None  # the `_Shared` new streams go to
        # `_Shared`s ditched with streams still checked out, or dialed while the
        # origin already had one: no new stream goes to them, each still counts
        # as a connection, and its last release closes it
        self.draining = []
        self.idle: list[tuple[typing.Any, float]] = []  # (h1 conn, idle_since); LIFO
        self.dialing: typing.Any = None  # event while a coalesced dial is in flight
        self.leased = 0  # h1 conns checked out exclusively


class ConnectionPool:
    """Pools httpunk connections per origin. `acquire()` returns
    `(connection, exclusive, reused)`; when `exclusive` is True (h1) the caller
    must hand the connection back via `release()` once the exchange is over.
    `reused` is True when the connection served earlier exchanges (an h1
    keep-alive checkout or the existing shared h2 connection) — the signal for
    retrying requests that die in the idle-reuse race."""

    def __init__(
        self,
        connector: typing.Callable[[Origin], typing.Awaitable[typing.Any]],
        *,
        backend: typing.Any,
        limits: Limits = DEFAULT_LIMITS,
    ) -> None:
        self._connector = connector
        self._backend = backend
        self._limits = limits
        self._lock = threading.Lock()  # guards state; never held across an await
        self._hosts: dict[Origin, _HostState] = {}
        self._count = 0  # live connections (in use + idle + being dialed)
        self._waiters: list[typing.Any] = []  # events of acquirers waiting for capacity
        self._closed = False
        self._closing = 0  # background closes still running (`_close_counted`)
        self._closing_done = None  # event of a `close()` waiting for them

    @property
    def connection_count(self) -> int:
        with self._lock:
            return self._count

    @property
    def idle_count(self) -> int:
        with self._lock:
            return sum(len(host.idle) for host in self._hosts.values())

    async def acquire(
        self,
        origin: Origin,
        *,
        connect_timeout: float | None = None,
        pool_timeout: float | None = None,
    ) -> tuple[typing.Any, bool, bool]:
        deadline = self._backend.monotonic() + pool_timeout if pool_timeout is not None else None
        while True:
            action, value, stale = self._attempt(origin)
            await self._close_all(stale)

            if action == "conn":
                conn, exclusive = value
                if exclusive:
                    return conn, True, True
                if await self._h2_ready(origin, conn, deadline):
                    return conn, False, True
                continue  # the shared connection died; re-attempt (re-dial)

            if action == "dial":
                conn = await self._dial(origin, connect_timeout)
                installed = self._install(origin, conn)
                if installed is None:
                    await self._close_conn(conn)
                    raise RuntimeError("The connection pool is closed.")
                return installed

            # action == "wait": either a coalesced dial or pool capacity
            await self._wait(value, deadline)

    async def release(self, origin: Origin, conn: typing.Any, *, discard: bool = False) -> None:
        """Return an exclusively-held (h1) connection to the idle set, or close
        it if it is no longer reusable. `discard=True` means the caller knows
        the last exchange did not complete cleanly (body not fully read, abort
        interrupted mid-teardown): such a connection must never be parked as
        keepalive, regardless of what `conn.closed` claims — its close path may
        have been cut off before the connection learned it was dead.

        A shared (h2) connection instead gives back one stream lease. `discard`
        is ignored there: an aborted exchange resets its own stream, never the
        connection — a genuinely dead connection surfaces via `conn.closed` at
        the next checkout."""
        if _is_multiplexed(conn):
            self._drop_shared_lease(origin, conn)
            return
        to_close = []
        with self._lock:
            host = self._hosts.get(origin)
            if host is not None:
                host.leased -= 1
            # `conn.busy` (httpunk >= 0.1.4) is the parser-level truth that an
            # exchange still holds the connection's in-flight slot: a release
            # interrupted mid-teardown can leave it set with `closed` still
            # False, and parking such a conn would wedge the next request.
            if discard or conn.closed or conn.busy or host is None or self._closed:
                self._count -= 1
                to_close.append(conn)
                self._prune_locked(origin)
            else:
                host.idle.append((conn, self._backend.monotonic()))
                to_close.extend(self._evict_over_keepalive_locked())
        await self._close_all(to_close)
        if not to_close:
            self._wake_waiters()  # an idle connection is now available for reuse

    async def close(self) -> None:
        with self._lock:
            self._closed = True
            conns = []
            dialing = []
            for host in self._hosts.values():
                if host.shared is not None:
                    conns.append(host.shared.conn)
                conns.extend(shared.conn for shared in host.draining)
                conns.extend(conn for conn, _ in host.idle)
                if host.dialing is not None:
                    dialing.append(host.dialing)
            self._hosts.clear()
            self._count = 0
        # acquirers coalesced on a dial still in flight: its entry is gone, so
        # nothing else would ever set their event
        for event in dialing:
            event.set()
        for conn in conns:
            await self._close_conn(conn)
        done = None
        with self._lock:
            if self._closing:
                if self._closing_done is None:
                    self._closing_done = self._backend.event()
                done = self._closing_done
        if done is not None:
            await done.wait()
        self._wake_waiters()

    async def __aenter__(self) -> ConnectionPool:
        return self

    async def __aexit__(self, exc_type: object, exc_value: object, exc_tb: object) -> bool:
        await self.close()
        return False

    # -- internals -----------------------------------------------------------

    def _attempt(self, origin: Origin) -> tuple[str, typing.Any, list[typing.Any]]:
        """One synchronous scheduling decision, under the lock. Returns
        (action, value, stale-connections-to-close)."""
        stale: list[typing.Any] = []
        with self._lock:
            if self._closed:
                raise RuntimeError("The connection pool is closed.")
            host = self._hosts.setdefault(origin, _HostState())
            now = self._backend.monotonic()
            expiry = self._limits.keepalive_expiry

            shared = host.shared
            if shared is not None:
                expired = shared.leases == 0 and expiry is not None and now - shared.idle_since >= expiry
                if shared.conn.closed or expired:
                    self._retire_shared_locked(host, stale)
                else:
                    shared.leases += 1  # given back by release()/_h2_ready failure
                    return "conn", (shared.conn, False), stale

            while host.idle:
                conn, since = host.idle.pop()
                if conn.closed or conn.busy or (expiry is not None and now - since >= expiry):
                    stale.append(conn)
                    self._count -= 1
                else:
                    host.leased += 1
                    return "conn", (conn, True), stale

            if host.dialing is not None and host.mode != "h1":
                return "wait", host.dialing, stale

            max_connections = self._limits.max_connections
            if max_connections is None or self._count < max_connections or self._reclaim_capacity_locked(now, stale):
                self._count += 1
                # the reclaim scan may have pruned this (empty) origin's entry;
                # reinsert the same object so the dialing event is observable
                self._hosts.setdefault(origin, host)
                if host.mode != "h1":
                    host.dialing = self._backend.event()
                return "dial", None, stale

            # every counted connection is genuinely in flight (or mid-dial):
            # only now may the request wait for capacity
            event = self._backend.event()
            self._waiters.append(event)
            self._prune_locked(origin)
            return "wait", event, stale

    async def _dial(self, origin: Origin, connect_timeout: float | None) -> typing.Any:
        if connect_timeout is None:
            try:
                return await self._connector(origin)
            except BaseException:
                self._abandon_dial(origin)
                raise

        abandoned, dialed, lock = False, [], threading.Lock()

        async def dial():
            conn = await self._connector(origin)
            with lock:
                if not abandoned:
                    dialed.append(conn)
                    return
            # the caller is gone: nobody takes it
            await self._close_conn(conn)

        try:
            _, completed = await self._backend.timeout(dial(), connect_timeout)
            if not completed:
                raise ConnectTimeout(f"Timed out connecting to {origin}")
        except BaseException:
            with lock:
                abandoned = True
                conn = dialed.pop() if dialed else None
            if conn is not None:
                # the caller gave up: hand over closing
                with self._lock:
                    self._closing += 1
                self._backend.spawn_detached(self._close_counted(conn))
            self._abandon_dial(origin)
            raise
        return dialed.pop()

    def _abandon_dial(self, origin: Origin) -> None:
        with self._lock:
            self._count -= 1
            host = self._hosts.get(origin)
            event = None
            if host is not None and host.dialing is not None:
                event, host.dialing = host.dialing, None
            self._prune_locked(origin)
        if event is not None:
            event.set()
        self._wake_waiters()

    def _install(self, origin: Origin, conn: typing.Any) -> tuple[typing.Any, bool, bool] | None:
        """Record a freshly-dialed connection and settle the origin's mode.
        None when the pool was closed while dialing: the connection is not
        recorded, and is the caller's to close."""
        with self._lock:
            if self._closed:
                return None
            host = self._hosts.setdefault(origin, _HostState())
            event, host.dialing = host.dialing, None
            if _is_multiplexed(conn):
                host.mode = "h2"
                shared = _Shared(conn, self._backend.monotonic())
                if host.shared is None:
                    host.shared = shared
                else:
                    # parallel dials of an origin known as h1 that negotiated
                    # h2: this one serves its dialer's request only
                    host.draining.append(shared)
                exclusive = False
            else:
                host.mode = "h1"
                host.leased += 1
                exclusive = True
        if event is not None:
            event.set()
        return conn, exclusive, False

    async def _h2_ready(self, origin: Origin, conn: typing.Any, deadline: float | None) -> bool:
        """Wait for a stream slot on the shared connection. False → the
        connection takes no more streams; the caller should re-attempt."""
        try:
            if deadline is None:
                await conn.ready()
            else:
                remaining = deadline - self._backend.monotonic()
                if remaining <= 0:
                    raise PoolTimeout("Timed out waiting for a connection from the pool")
                _, completed = await self._backend.timeout(conn.ready(), remaining)
                if not completed:
                    raise PoolTimeout("Timed out waiting for a connection from the pool")
        except (PoolTimeout, ConnectTimeout):
            self._drop_shared_lease(origin, conn)
            raise
        except Exception:
            # ready() raises when the connection failed or the peer sent GOAWAY
            self._drop_shared_lease(origin, conn)
            stale = []
            with self._lock:
                host = self._hosts.get(origin)
                if host is not None and host.shared is not None and host.shared.conn is conn:
                    self._retire_shared_locked(host, stale)
                    self._prune_locked(origin)
            if stale:
                await self._close_conn(conn)
            self._wake_waiters()
            return False
        except BaseException:
            # cancellation while waiting for a stream slot: the caller will
            # never release, so give the lease back here
            self._drop_shared_lease(origin, conn)
            raise
        return True

    async def _wait(self, event: typing.Any, deadline: float | None) -> None:
        try:
            if deadline is None:
                await event.wait()
                return
            remaining = deadline - self._backend.monotonic()
            if remaining <= 0:
                raise PoolTimeout("Timed out waiting for a connection from the pool")
            _, completed = await self._backend.timeout(event.wait(), remaining)
            if not completed:
                raise PoolTimeout("Timed out waiting for a connection from the pool")
        finally:
            with self._lock:
                if event in self._waiters:
                    self._waiters.remove(event)

    def _drop_shared_lease(self, origin: Origin, conn: typing.Any) -> None:
        """Give back one stream lease on a shared connection of the origin.
        When the lease count reaches zero, the origin's current connection
        becomes reclaimable capacity (and its LRU key is stamped); a draining
        one leaves the pool, frees its slot and is closed in the background, so
        that no caller's cancellation can cut the close short. Either way
        capacity waiters may proceed, and are woken here: no path giving a
        lease back can forget them. A connection the pool does not hold (the
        pool was closed) is a no-op."""
        with self._lock:
            host = self._hosts.get(origin)
            if host is None:
                return
            shared = host.shared
            draining = shared is None or shared.conn is not conn
            if draining:
                shared = next((entry for entry in host.draining if entry.conn is conn), None)
            if shared is None or shared.leases == 0:
                return
            shared.leases -= 1
            if shared.leases:
                return
            if draining:
                host.draining.remove(shared)
                self._count -= 1
                self._prune_locked(origin)
                self._closing += 1
            else:
                shared.idle_since = self._backend.monotonic()
        if draining:
            self._backend.spawn_detached(self._close_counted(conn))
        self._wake_waiters()

    def _retire_shared_locked(self, host, stale):
        """Under the lock: take the origin's shared connection out of service.
        With no stream checked out it lands in `stale` (closed by the caller)
        and its slot is freed: returns True. Otherwise it drains: `closed`
        also means the peer sent GOAWAY, and is still serving those streams."""
        shared, host.shared = host.shared, None
        if shared.leases:
            host.draining.append(shared)
            return False
        stale.append(shared.conn)
        self._count -= 1
        return True

    def _reclaim_capacity_locked(self, now: float, stale: list[typing.Any]) -> bool:
        """Under the lock, at capacity pressure: free a slot by culling idle
        capacity — the owner-side `retain` pass the modern hyper-util pool
        expects its owner to drive (see the module docstring). Victims land in
        `stale` (closed by the caller); returns True if a slot was freed.

        Pass 1 purges everything stale — shared conns that are closed, or
        expired with no lease out, and idle h1 conns that are
        closed/busy/expired — freeing possibly several slots at
        once (dead weight can serve no one); a closed shared conn with leases
        out drains instead, and frees none. Only if that freed no slot does
        pass 2 evict the single least-recently-used live entry, comparing idle
        h1 conns (parked-since) and zero-lease shared h2 conns (idle-since) on
        one LRU scale: protocol-blind, so which origin pays for capacity never
        depends on what its server negotiated. The requesting origin cannot be
        a victim: `_attempt` already consumed its idle/shared entries."""
        freed = False
        expiry = self._limits.keepalive_expiry
        for origin in list(self._hosts):
            host = self._hosts[origin]
            shared = host.shared
            if shared is not None and (
                shared.conn.closed or (shared.leases == 0 and expiry is not None and now - shared.idle_since >= expiry)
            ):
                freed |= self._retire_shared_locked(host, stale)
            if host.idle:
                keep = []
                for entry in host.idle:
                    conn, since = entry
                    if conn.closed or conn.busy or (expiry is not None and now - since >= expiry):
                        stale.append(conn)
                        self._count -= 1
                        freed = True
                    else:
                        keep.append(entry)
                host.idle = keep
            self._prune_locked(origin)
        if freed:
            return True

        best: tuple[float, Origin, str] | None = None
        for origin, host in self._hosts.items():
            if host.idle and (best is None or host.idle[0][1] < best[0]):
                best = (host.idle[0][1], origin, "idle")
            if (
                host.shared is not None
                and host.shared.leases == 0
                and (best is None or host.shared.idle_since < best[0])
            ):
                best = (host.shared.idle_since, origin, "shared")
        if best is None:
            return False
        _, origin, kind = best
        host = self._hosts[origin]
        if kind == "idle":
            conn, _ = host.idle.pop(0)
        else:
            conn, host.shared = host.shared.conn, None
        stale.append(conn)
        self._count -= 1
        self._prune_locked(origin)
        return True

    def _evict_over_keepalive_locked(self) -> list[typing.Any]:
        """Under the lock: pop the oldest idle connections beyond the keepalive cap."""
        cap = self._limits.max_keepalive_connections
        if cap is None:
            return []
        evicted = []
        while sum(len(host.idle) for host in self._hosts.values()) > cap:
            origin, oldest_host = min(
                ((origin, host) for origin, host in self._hosts.items() if host.idle),
                key=lambda item: item[1].idle[0][1],
            )
            conn, _ = oldest_host.idle.pop(0)
            evicted.append(conn)
            self._count -= 1
            self._prune_locked(origin)
        return evicted

    def _prune_locked(self, origin: Origin) -> None:
        """Under the lock: drop the origin's entry once nothing references it.
        Only the cached `mode` hint is lost; `setdefault` recreates on demand."""
        host = self._hosts.get(origin)
        if (
            host is not None
            and host.shared is None
            and not host.draining
            and not host.idle
            and host.dialing is None
            and host.leased == 0
        ):
            del self._hosts[origin]

    async def _close_all(self, conns: list[typing.Any]) -> None:
        for conn in conns:
            await self._close_conn(conn)
        if conns:
            self._wake_waiters()

    async def _close_conn(self, conn: typing.Any) -> None:
        with contextlib.suppress(Exception):
            await conn.__aexit__(None, None, None)

    async def _close_counted(self, conn):
        """A close run as a detached task, for a connection whose caller cannot
        wait for it. Whoever spawns it increments `_closing` first: `close()`
        waits for the count to reach zero."""
        try:
            await self._close_conn(conn)
        finally:
            done = None
            with self._lock:
                self._closing -= 1
                if self._closing == 0:
                    done, self._closing_done = self._closing_done, None
            if done is not None:
                done.set()

    def _wake_waiters(self) -> None:
        with self._lock:
            waiters, self._waiters = self._waiters, []
        for event in waiters:
            event.set()
