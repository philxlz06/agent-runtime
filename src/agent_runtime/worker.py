import asyncio
import logging

from agent_runtime.step import LeaseLostError
from agent_runtime.workflow import run_workflow, REGISTRY
import signal
import os
import secrets
import importlib

log = logging.getLogger(__name__)

LEASE_SECONDS = 30

def load_workflow_modules(spec):
    """Import each module named in spec (comma-separated), so its @workflow functions register."""
    for name in spec.split(","):
        importlib.import_module(name.strip())

async def claim_run(conn, worker_id, lease_seconds=LEASE_SECONDS):
    """Atomically take the oldest pending run and lease it. Returns its id, or None."""
    cur = await conn.execute(
        """
        UPDATE runs
        SET status = 'running',
            lease_owner = %s,
            lease_expires_at = now() + %s * interval '1 second',
            lease_version = lease_version + 1,              
            updated_at = now()
        WHERE id = (
            SELECT id FROM runs
            WHERE (status = 'pending'
                OR (status = 'running' AND lease_expires_at < now()))
                AND workflow_name = ANY(%s)
            ORDER BY created_at
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        )
        RETURNING id, lease_version
        """,
        (worker_id, lease_seconds, list(REGISTRY)),
    )
    row = await cur.fetchone()
    return row if row else None


async def process_run(pool, run_id, lease_version, lease_seconds=LEASE_SECONDS):
    """Run one claimed run with a heartbeat beside it. Never raises."""
    async with pool.connection() as work_conn, pool.connection() as hb_conn:
        hb = asyncio.create_task(heartbeat(hb_conn, run_id, lease_version, lease_seconds))
        try:
            await run_workflow(work_conn, run_id, lease_version=lease_version)
        except LeaseLostError:
            log.warning("lost the lease on run %s; another worker has it", run_id)
        except Exception:
            log.exception("run %s failed", run_id)
        finally:
            hb.cancel()
            try:
                await hb
            except asyncio.CancelledError:
                pass


async def worker_loop(pool, worker_id, *, lease_seconds=LEASE_SECONDS,
                      poll_interval=1.0, stop=None):
    """Claim and run work forever, until `stop` is set."""
    while not (stop and stop.is_set()):
        async with pool.connection() as conn:
            claim = await claim_run(conn, worker_id, lease_seconds)
        if claim is None:
            await asyncio.sleep(poll_interval)
            continue
        run_id, lease_version = claim
        await process_run(pool, run_id, lease_version, lease_seconds)


async def renew_lease(conn, run_id, lease_version, lease_seconds=LEASE_SECONDS):
    """Push the lease forward. Returns False if our ticket is no longer current."""
    cur = await conn.execute(
        """
        UPDATE runs
        SET lease_expires_at = now() + %s * interval '1 second', updated_at = now()
        WHERE id = %s AND lease_version = %s AND status = 'running'
        """,
        (lease_seconds, run_id, lease_version),
    )
    return cur.rowcount == 1


async def heartbeat(conn, run_id, lease_version, lease_seconds=LEASE_SECONDS, every=None):
    """Renew the lease every few seconds, until cancelled or the lease is lost."""
    every = every or lease_seconds / 3
    while True:
        await asyncio.sleep(every)
        if not await renew_lease(conn, run_id, lease_version, lease_seconds):
            return

        
def install_stop_signals(stop):
    """When asked to stop (docker stop, Ctrl+C), finish the current run and exit."""
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)


async def main():
    import os
    import socket

    from psycopg_pool import AsyncConnectionPool

    load_workflow_modules(os.environ.get("WORKFLOW_MODULES", "agent_runtime.demo"))
    from agent_runtime.db import DSN

    lease = float(os.environ.get("LEASE_SECONDS", LEASE_SECONDS))
    worker_id = f"{socket.gethostname()}-{os.getpid()}-{secrets.token_hex(2)}"
    stop = asyncio.Event()
    install_stop_signals(stop)
    async with AsyncConnectionPool(
        DSN, kwargs={"autocommit": True}, min_size=1, max_size=4, open=False
    ) as pool:
        listener = None
        if os.environ.get("DEMO_KILLS") == "1":
            listener = asyncio.create_task(kill_listener(pool, worker_id))
        await worker_loop(pool, worker_id, lease_seconds=lease, stop=stop)
        if listener:
            listener.cancel()




async def claim_kill_request(conn, worker_id):
    """Claim a pending kill request, but ONLY if this worker is in the middle of a run."""
    cur = await conn.execute(
        "UPDATE kill_requests SET claimed_by = %s, claimed_at = now() "
        "WHERE id = (SELECT id FROM kill_requests "
        "            WHERE claimed_by IS NULL AND requested_at > now() - interval '60 seconds' "
        "            ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1) "
        "AND EXISTS (SELECT 1 FROM runs WHERE status = 'running' AND lease_owner = %s) "
        "RETURNING id",
        (worker_id, worker_id),
    )
    return await cur.fetchone()


async def kill_listener(pool, worker_id, every=1.0):
    """Demo only: check every second whether a visitor asked to kill a busy worker."""
    while True:
        await asyncio.sleep(every)
        async with pool.connection() as conn:
            claimed = await claim_kill_request(conn, worker_id)
        if claimed:
            log.warning("kill request %s claimed, dying now (demo)", claimed[0])
            os._exit(137)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
