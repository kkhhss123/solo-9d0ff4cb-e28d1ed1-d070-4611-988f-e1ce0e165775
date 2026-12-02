"""A small async PostgreSQL connection pool with exactly two connections.

Design constraints required by the delivery-report API:

* The pool holds at most **two** physical connections. A third request queues
  and waits for a connection; waiters are always served strictly FIFO, no
  matter whether the connection they receive is a healthy one returned by
  another request or a freshly re-opened replacement.
* A new-version request can take the idle connection while an old-version
  request is still running on the other one.
* Each connection keeps **at most one** prepared statement. Repeated queries
  of the same caliber on the same connection reuse it; switching caliber on a
  connection caching another statement deallocates the old one first.
* If a query raises, the error propagates to the caller (the report still
  returns an error) and the broken physical connection is closed. A
  background task re-opens the slot with the **same logical conn number** and
  retries with backoff while the database refuses connections. As soon as
  the database accepts new connections again, the replacement is handed to
  the oldest queued waiter automatically -- the queued report never has to be
  re-sent.
* While a slot is reconnecting, its slot stays reserved, so the pool never
  opens a third physical connection and a later request cannot jump the
  queue. A healthy connection returned on the other slot during reconnect is
  offered to the head waiter immediately.
"""
from __future__ import annotations

import asyncio
import logging
from collections import deque
from contextlib import asynccontextmanager
from typing import Optional

import psycopg
from psycopg.pq import TransactionStatus

logger = logging.getLogger("report.pool")

# Backoff timings for the background reconnect loop. Fast enough to recover
# promptly in tests, capped so a long database outage stays quiet.
_RECONNECT_BACKOFF_START = 0.05
_RECONNECT_BACKOFF_MAX = 0.5


class PooledConnection:
    """A single physical connection plus its per-connection bookkeeping."""

    def __init__(self, conn, conn_no: int):
        self.conn = conn
        self.conn_no = conn_no              # stable logical id (1 or 2)
        self.backend_pid: Optional[int] = None
        self.prepared_caliber: Optional[int] = None  # caliber version prepared
        self.executions = 0                 # EXECUTE count on this connection
        self.prepares = 0                   # PREPARE count on this connection

    async def refresh_pid(self) -> None:
        cur = await self.conn.execute("SELECT pg_backend_pid()")
        row = await cur.fetchone()
        self.backend_pid = row[0]

    async def deallocate_all(self) -> None:
        if self.prepared_caliber is not None:
            await self.conn.execute("DEALLOCATE ALL")
            logger.info(
                "conn#%s deallocated statement for caliber v%s",
                self.conn_no,
                self.prepared_caliber,
            )
            self.prepared_caliber = None

    def snapshot(self) -> dict:
        return {
            "conn_no": self.conn_no,
            "backend_pid": self.backend_pid,
            "prepared_caliber": self.prepared_caliber,
            "prepares": self.prepares,
            "executions": self.executions,
        }

    async def inspect(self) -> dict:
        """Snapshot plus the real server-side prepared statement names."""
        cur = await self.conn.execute(
            "SELECT name FROM pg_prepared_statements ORDER BY name"
        )
        names = [row[0] for row in await cur.fetchall()]
        snap = self.snapshot()
        snap["server_prepared_statements"] = names
        return snap


class _Slot:
    """One fixed logical connection slot (conn_no never changes).

    A slot is in exactly one of these states:

    * ``idle``        -- a physical connection is parked, ready to lend;
    * ``busy``        -- the physical connection is checked out;
    * ``reconnecting``-- the previous physical connection broke and a
                         background task is trying to replace it; the slot
                         stays reserved (no duplicate opens, no queue jumps);
    * ``empty``       -- never opened yet and nobody is opening it.
    """

    def __init__(self, conn_no: int):
        self.conn_no = conn_no
        self.pc: Optional[PooledConnection] = None
        self.checked_out = False
        self.reconnecting = False
        self.reconnect_task: Optional[asyncio.Task] = None
        # Test hook: the next N (re)connect attempts on this slot fail with a
        # simulated OperationalError, emulating "database not accepting
        # connections yet". Always zero in normal operation.
        self.fail_next_opens = 0

    def state(self) -> str:
        if self.reconnecting:
            return "reconnecting"
        if self.checked_out:
            return "busy"
        if self.pc is not None:
            return "idle"
        return "empty"


class TwoConnectionPool:
    def __init__(self, dsn: str, size: int = 2):
        if size != 2:
            raise ValueError("this pool is intentionally fixed at 2 connections")
        self._dsn = dsn
        self._size = size
        self._slots = [_Slot(1), _Slot(2)]
        # Idle slots in lend order: take from the head, park returns at the
        # tail, so serial traffic rotates across both physical connections
        # instead of always reusing the first slot.
        self._idle: deque = deque()
        # FIFO queue of futures representing requests waiting for a slot.
        self._waiters: deque = deque()
        self._lock = asyncio.Lock()
        self._closed = False

    # ------------------------------------------------------------------ stats
    @property
    def size(self) -> int:
        return self._size

    @property
    def opened(self) -> int:
        """Physical connections currently held by the pool (busy or idle)."""
        return sum(1 for s in self._slots if s.pc is not None)

    @property
    def checked_out(self) -> int:
        return sum(1 for s in self._slots if s.checked_out)

    @property
    def idle_count(self) -> int:
        return len(self._idle)

    @property
    def waiters(self) -> int:
        return sum(1 for f in self._waiters if not f.cancelled())

    @property
    def will_queue(self) -> bool:
        """True when a request admitted right now would have to wait.

        Every slot is either busy with a checked-out connection or reserved
        by an in-flight reconnect.
        """
        return all(s.checked_out or s.reconnecting for s in self._slots)

    # ------------------------------------------------------------- connection
    async def _open_connection(
        self, conn_no: int, slot: Optional[_Slot] = None
    ) -> PooledConnection:
        if slot is not None and slot.fail_next_opens > 0:
            # Deterministic test hook for "reconnect attempt failed".
            slot.fail_next_opens -= 1
            raise psycopg.OperationalError(
                f"injected connection-open failure for conn#{conn_no} "
                f"({slot.fail_next_opens} failing attempt(s) still armed)"
            )
        raw = await psycopg.AsyncConnection.connect(self._dsn, autocommit=True)
        # Disable psycopg's own automatic prepared-statement caching so the
        # ONLY prepared statement on a physical connection is the report one
        # managed by this service (one-statement-per-connection requirement).
        raw.prepare_threshold = None
        pc = PooledConnection(raw, conn_no)
        await pc.refresh_pid()
        logger.info(
            "opened pool connection conn#%s backend_pid=%s", conn_no, pc.backend_pid
        )
        return pc

    async def _safe_close(self, pc: PooledConnection) -> None:
        try:
            await pc.conn.close()
        except Exception:
            logger.debug(
                "error closing broken conn#%s", pc.conn_no, exc_info=True
            )

    # ---------------------------------------------------------------- acquire
    @asynccontextmanager
    async def acquire(self):
        """Acquire a connection; queue (strict FIFO) when both slots are busy."""
        pc = await self._take_connection()
        broken = False
        try:
            yield pc
        except Exception:
            broken = True
            raise
        finally:
            await self._release(pc, broken)

    async def _take_connection(self) -> PooledConnection:
        loop = asyncio.get_running_loop()
        waiter: Optional[asyncio.Future] = None
        async with self._lock:
            if self._closed:
                raise RuntimeError("pool is closed")

            # 1) An idle physical connection: lend the head of the idle deque
            #    (returns park at the tail, so connections rotate FIFO).
            if self._idle:
                slot = self._idle.popleft()
                slot.checked_out = True
                return slot.pc

            # 2) A free, non-reconnecting slot: reserve it and open a new
            #    physical connection below, outside the lock.
            opening_slot: Optional[_Slot] = None
            for slot in self._slots:
                if slot.pc is None and not slot.checked_out and not slot.reconnecting:
                    opening_slot = slot
                    slot.checked_out = True
                    break

            if opening_slot is None:
                # 3) Both slots are reserved (busy or reconnecting): queue.
                waiter = loop.create_future()
                waiter.add_done_callback(self._waiter_done)
                self._waiters.append(waiter)

        if waiter is not None:
            # The connection (idle return or successful reconnect) is
            # delivered to this future in FIFO order by _offer_locked().
            pc = await waiter
            return pc

        assert opening_slot is not None
        try:
            pc = await self._open_connection(opening_slot.conn_no, opening_slot)
        except BaseException:
            # Initial open failed: keep the slot reserved and let a
            # background task keep retrying, so already-queued requests are
            # served automatically once the database accepts connections.
            async with self._lock:
                opening_slot.checked_out = False
                opening_slot.pc = None
                if not self._closed:
                    self._spawn_reconnect_locked(opening_slot)
            raise
        async with self._lock:
            # The slot was already marked checked_out when it was reserved;
            # it joins the idle deque only on release via _offer_locked.
            opening_slot.pc = pc
        return pc

    def _waiter_done(self, fut: asyncio.Future) -> None:
        # Drop cancelled waiters so they can neither receive a connection nor
        # block the FIFO hand-off.
        if fut.cancelled():
            try:
                self._waiters.remove(fut)
            except ValueError:
                pass

    # ---------------------------------------------------------------- release
    async def _release(self, pc: PooledConnection, broken: bool) -> None:
        slot = self._slots[pc.conn_no - 1]

        if broken:
            # Close the broken physical connection and recover the slot in a
            # background reconnect task carrying the same conn_no. The slot
            # stays reserved meanwhile, so waiters keep their FIFO position
            # and no duplicate physical connection is opened.
            async with self._lock:
                slot.checked_out = False
                slot.pc = None
                if not self._closed:
                    self._spawn_reconnect_locked(slot)
            await self._safe_close(pc)
            return

        # Healthy return: never park or hand over a connection stuck in an
        # aborted transaction. If the rollback itself fails, treat it as
        # broken and go through reconnect instead.
        try:
            if pc.conn.info.transaction_status == TransactionStatus.INERROR:
                await pc.conn.execute("ROLLBACK")
        except Exception:
            logger.exception(
                "rollback failed on conn#%s; treating connection as broken",
                pc.conn_no,
            )
            async with self._lock:
                slot.checked_out = False
                slot.pc = None
                if not self._closed:
                    self._spawn_reconnect_locked(slot)
            await self._safe_close(pc)
            return

        async with self._lock:
            slot.checked_out = False
            if self._closed:
                close_on_shutdown = pc
            else:
                close_on_shutdown = None
                self._offer_locked(slot, pc)
        if close_on_shutdown is not None:
            await self._safe_close(close_on_shutdown)

    def _offer_locked(self, slot: _Slot, pc: PooledConnection) -> None:
        """Hand a usable connection to the oldest live waiter, else park it.

        Shared by healthy returns and successful reconnects, which is what
        guarantees one global FIFO order across both sources of connections.
        When parked, the slot joins the tail of the idle deque so lending
        rotates across the two physical connections.
        """
        while self._waiters:
            fut = self._waiters.popleft()
            if fut.cancelled():
                continue
            slot.checked_out = True
            fut.set_result(pc)
            return
        # Nobody waiting: the connection becomes idle at the tail of the queue.
        self._idle.append(slot)

    # -------------------------------------------------------------- reconnect
    def _spawn_reconnect_locked(self, slot: _Slot) -> None:
        task = slot.reconnect_task
        if task is not None and not task.done():
            return
        slot.reconnecting = True
        slot.reconnect_task = asyncio.create_task(self._reconnect_loop(slot))

    async def _reconnect_loop(self, slot: _Slot) -> None:
        """Keep trying to replace slot's broken physical connection.

        Runs entirely in the background. On success the fresh connection is
        offered to the head waiter (FIFO) without any client re-sending.
        """
        delay = _RECONNECT_BACKOFF_START
        try:
            while True:
                try:
                    fresh = await self._open_connection(slot.conn_no, slot)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.warning(
                        "conn#%s reopen failed; retrying in %.2fs",
                        slot.conn_no,
                        delay,
                        exc_info=True,
                    )
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, _RECONNECT_BACKOFF_MAX)
                    continue

                async with self._lock:
                    if self._closed:
                        slot.reconnecting = False
                        slot.reconnect_task = None
                        stale = fresh
                    else:
                        stale = None
                        slot.pc = fresh
                        slot.reconnecting = False
                        slot.reconnect_task = None
                        self._offer_locked(slot, fresh)
                if stale is not None:
                    await self._safe_close(stale)
                    return
                logger.info(
                    "conn#%s re-opened (backend_pid=%s); slot recovered",
                    slot.conn_no,
                    fresh.backend_pid,
                )
                return
        except asyncio.CancelledError:
            logger.info("conn#%s reconnect task cancelled (pool closing)", slot.conn_no)
            raise
        finally:
            async with self._lock:
                slot.reconnecting = False

    # ------------------------------------------------------------- test hooks
    async def inject_open_failures(self, conn_no: int, count: int) -> dict:
        """Arm ``count`` failing (re)connect attempts for one logical slot.

        Test/debug support for emulating database-outage reconnect failures.
        """
        slot = self._slots[conn_no - 1]
        async with self._lock:
            slot.fail_next_opens = count
            return self._slot_snapshot(slot)

    # ------------------------------------------------------------------ close
    async def close(self) -> None:
        async with self._lock:
            self._closed = True
            for fut in list(self._waiters):
                if not fut.cancelled():
                    fut.set_exception(RuntimeError("pool is closed"))
            reconnect_tasks = [
                s.reconnect_task
                for s in self._slots
                if s.reconnect_task is not None and not s.reconnect_task.done()
            ]
            idle_slots = list(self._idle)
            self._idle.clear()
        for task in reconnect_tasks:
            task.cancel()
        for task in reconnect_tasks:
            try:
                await task
            except BaseException:
                pass
        for slot in idle_slots:
            if slot.pc is not None:
                await self._safe_close(slot.pc)

    # ----------------------------------------------------------------- status
    def _slot_snapshot(self, slot: _Slot) -> dict:
        return {
            "conn_no": slot.conn_no,
            "state": slot.state(),
            "fail_next_opens": slot.fail_next_opens,
        }

    def status(self) -> dict:
        idle = [
            s.pc.snapshot()
            for s in self._idle
            if s.pc is not None
        ]
        return {
            "size": self._size,
            "opened": self.opened,
            "checked_out": self.checked_out,
            "waiters": self.waiters,
            "idle_connections": idle,
            "slots": [self._slot_snapshot(s) for s in self._slots],
        }

    async def astatus(self) -> dict:
        """Like status(), but also asks each idle connection's server for the
        real list of prepared statements (only safe on idle connections)."""
        conns = []
        for slot in list(self._idle):
            if slot.pc is None:
                continue
            try:
                conns.append(await slot.pc.inspect())
            except Exception as exc:  # connection may have gone away
                snap = slot.pc.snapshot()
                snap["server_prepared_statements"] = f"inspect failed: {exc}"
                conns.append(snap)
        return {
            "size": self._size,
            "opened": self.opened,
            "checked_out": self.checked_out,
            "waiters": self.waiters,
            "idle_connections": conns,
            "slots": [self._slot_snapshot(s) for s in self._slots],
        }
