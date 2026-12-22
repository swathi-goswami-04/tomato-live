"""Queue-driven dispatch. Redis ZSET = delayed job queue; Postgres row locks = correctness."""
import asyncio, logging, time
from app import core
from app.core import AppError, new_id, publish

log = logging.getLogger("dispatch")
QUEUE = "dispatch:queue"
POP = """local j = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 1)
if j[1] then redis.call('ZREM', KEYS[1], j[1]) end
return j[1]"""
LOAD = """SELECT (SELECT count(*) FROM orders WHERE rider_id=$1 AND status NOT IN ('DELIVERED','CANCELLED'))
 + (SELECT count(*) FROM offers WHERE rider_id=$1 AND status='pending' AND expires_at > clock_timestamp()
    AND order_id <> $2)"""

async def enqueue(order_id, delay=0.0, nx=False):
    # without nx, only ever move a job EARLIER
    await core.r.zadd(QUEUE, {order_id: time.time() + delay}, nx=nx, lt=not nx)

async def dispatch(order_id):
    async with core.db.acquire() as c, c.transaction():
        o = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
        if not o or o["status"] != "READY" or o["rider_id"]:
            return
        await c.execute("UPDATE offers SET status='expired' WHERE order_id=$1 AND status='pending' "
                        "AND expires_at <= clock_timestamp()", order_id)
        left = await c.fetchval("SELECT extract(epoch FROM expires_at - clock_timestamp())::float8 "
                                "FROM offers WHERE order_id=$1 AND status='pending'", order_id)
        if left is not None:
            return await enqueue(order_id, left + 0.05)
        rest = await c.fetchrow("SELECT lat,lng FROM users WHERE id=$1", o["restaurant_id"])
        near = await core.r.geosearch("riders:geo", longitude=rest["lng"], latitude=rest["lat"],
                                      radius=core.RADIUS_KM, unit="km", sort="ASC", count=500)
        fresh = set(await core.r.zrangebyscore("riders:seen", time.time() - core.STALE_AFTER, "+inf"))
        # skip riders who recently had this order; they become eligible again after 3 rounds
        tried = {x["rider_id"] for x in await c.fetch(
            "SELECT rider_id FROM offers WHERE order_id=$1 AND created_at > now() - make_interval(secs => $2)",
            order_id, float(core.OFFER_TTL * 3))}
        for rider in near:
            if rider not in fresh or rider in tried:
                continue
            # SKIP LOCKED: if another dispatcher holds this rider, move on instead of waiting
            u = await c.fetchrow("SELECT capacity FROM users WHERE id=$1 FOR UPDATE SKIP LOCKED", rider)
            if not u or await c.fetchval(LOAD, rider, order_id) >= u["capacity"]:
                continue
            await c.execute("INSERT INTO offers(id,order_id,rider_id,expires_at) VALUES($1,$2,$3,"
                            "clock_timestamp() + make_interval(secs => $4))",
                            new_id("off"), order_id, rider, float(core.OFFER_TTL))
            return await enqueue(order_id, core.OFFER_TTL + 0.05)
    await enqueue(order_id, 2)  # nobody available, retry

async def accept(rider_id, offer_id):
    async with core.db.acquire() as c, c.transaction():
        order_id = await c.fetchval("SELECT order_id FROM offers WHERE id=$1 AND rider_id=$2", offer_id, rider_id)
        if not order_id:
            raise AppError(404, "NOT_FOUND", "Offer not found")
        # lock order then rider, the same sequence as dispatch()
        o = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
        u = await c.fetchrow("SELECT capacity FROM users WHERE id=$1 FOR UPDATE", rider_id)
        f = await c.fetchrow("SELECT status, expires_at > clock_timestamp() AS live FROM offers WHERE id=$1", offer_id)
        if f["status"] == "accepted" and o["rider_id"] == rider_id:
            return order_id
        if f["status"] != "pending" or not f["live"]:
            raise AppError(409, "OFFER_EXPIRED", "Offer is no longer open")
        if o["status"] != "READY" or o["rider_id"]:
            raise AppError(409, "ORDER_UNAVAILABLE", "Order is no longer available")
        if await c.fetchval(LOAD, rider_id, order_id) >= u["capacity"]:
            raise AppError(409, "CAPACITY_FULL", "You are at capacity")
        await c.execute("UPDATE orders SET rider_id=$1, assigned_at=now() WHERE id=$2", rider_id, order_id)
        await c.execute("UPDATE offers SET status='accepted' WHERE id=$1", offer_id)
    await core.r.sadd(f"rider:{rider_id}:orders", order_id)
    await publish(order_id, "assigned", {"order_id": order_id, "rider_id": rider_id})
    return order_id

async def worker():
    while True:
        try:
            job = await core.r.eval(POP, 1, QUEUE, time.time())
            if not job:
                await asyncio.sleep(0.1)
                continue
            await dispatch(job)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("dispatch failed")  # the sweeper re-queues it
            await asyncio.sleep(0.5)

async def sweeper():
    """Recovers lost jobs and marks silent riders offline."""
    while True:
        try:
            for x in await core.db.fetch(
                    "SELECT id FROM orders o WHERE status='READY' AND rider_id IS NULL AND NOT EXISTS "
                    "(SELECT 1 FROM offers f WHERE f.order_id=o.id AND status='pending' AND expires_at > now())"):
                await enqueue(x["id"], nx=True)
            stale = await core.r.zrangebyscore("riders:seen", 0, time.time() - core.STALE_AFTER)
            if stale:
                # a ping racing this removal is repaired by the next ping, 5 s later
                await core.r.zrem("riders:geo", *stale)
                await core.r.zremrangebyscore("riders:seen", 0, time.time() - core.STALE_AFTER)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("sweep failed")
        await asyncio.sleep(3)
