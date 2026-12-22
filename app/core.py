import base64, hashlib, hmac, json, math, os, secrets, time, uuid
import asyncpg, jwt
import redis.asyncio as aioredis
from fastapi import Depends, Query
from fastapi.security import HTTPBearer

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://tomato:tomato@localhost:5432/tomato")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
JWT_SECRET = os.getenv("JWT_SECRET", "dev-only-change-me-please-32-bytes-min")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
EVAL_HOOKS = os.getenv("EVAL_HOOKS", "0") == "1"
RADIUS_KM = float(os.getenv("RADIUS_KM", "5"))
OFFER_TTL = int(os.getenv("OFFER_TTL", "30"))
STALE_AFTER = 60

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(
  id text PRIMARY KEY, role text NOT NULL, email text UNIQUE, pw text,
  capacity int NOT NULL DEFAULT 2, lat float8, lng float8);
CREATE TABLE IF NOT EXISTS orders(
  id text PRIMARY KEY, customer_id text NOT NULL REFERENCES users, restaurant_id text NOT NULL REFERENCES users,
  rider_id text REFERENCES users, status text NOT NULL DEFAULT 'PLACED',
  payment_status text NOT NULL DEFAULT 'PENDING', total numeric(12,2) NOT NULL, items jsonb NOT NULL,
  lat float8 NOT NULL, lng float8 NOT NULL, prep_minutes int NOT NULL DEFAULT 15,
  idem_key text NOT NULL, req_hash text NOT NULL,
  created_at timestamptz DEFAULT now(), paid_at timestamptz, accepted_at timestamptz, ready_at timestamptz,
  assigned_at timestamptz, picked_up_at timestamptz, delivered_at timestamptz, cancelled_at timestamptz,
  UNIQUE(customer_id, idem_key));
CREATE TABLE IF NOT EXISTS offers(
  id text PRIMARY KEY, order_id text NOT NULL REFERENCES orders, rider_id text NOT NULL REFERENCES users,
  status text NOT NULL DEFAULT 'pending', created_at timestamptz DEFAULT now(), expires_at timestamptz NOT NULL);
CREATE UNIQUE INDEX IF NOT EXISTS one_live_offer ON offers(order_id) WHERE status='pending';
CREATE INDEX IF NOT EXISTS offers_rider ON offers(rider_id) WHERE status='pending';
CREATE INDEX IF NOT EXISTS orders_rider ON orders(rider_id);
CREATE TABLE IF NOT EXISTS webhook_events(id text PRIMARY KEY, received_at timestamptz DEFAULT now());
"""

db: asyncpg.Pool = None
r: aioredis.Redis = None

async def connect():
    global db, r
    db = await asyncpg.create_pool(DATABASE_URL, min_size=2, max_size=int(os.getenv("POOL_SIZE", "20")))
    async with db.acquire() as c, c.transaction():
        await c.execute("SELECT pg_advisory_xact_lock(1)")
        await c.execute(SCHEMA)
    r = aioredis.from_url(REDIS_URL, decode_responses=True)

async def close():
    await db.close()
    await r.aclose()

class AppError(Exception):
    def __init__(self, status, code, message, details=None):
        self.status, self.code, self.message, self.details = status, code, message, details

def new_id(prefix): return f"{prefix}_{uuid.uuid4().hex[:16]}"

def hash_pw(pw, salt=None):
    salt = salt or secrets.token_hex(8)
    return salt + "$" + hashlib.scrypt(pw.encode(), salt=salt.encode(), n=2**14, r=8, p=1).hex()

def check_pw(pw, stored):
    return hmac.compare_digest(hash_pw(pw, stored.split("$")[0]), stored)

def make_token(uid, role):
    return jwt.encode({"sub": uid, "role": role, "exp": int(time.time()) + 86400}, JWT_SECRET, "HS256")

bearer = HTTPBearer(auto_error=False)

def auth(*roles):
    def dep(cred=Depends(bearer), token: str | None = Query(None, include_in_schema=False)):
        raw = cred.credentials if cred else token
        if not raw:
            raise AppError(401, "UNAUTHENTICATED", "Bearer token required")
        try:
            u = jwt.decode(raw, JWT_SECRET, algorithms=["HS256"])
        except jwt.PyJWTError:
            raise AppError(401, "UNAUTHENTICATED", "Invalid or expired token")
        if roles and u["role"] not in roles:
            raise AppError(403, "FORBIDDEN", "Your role cannot do this")
        return u
    return dep

def km(a_lat, a_lng, b_lat, b_lng):
    p1, p2 = math.radians(a_lat), math.radians(b_lat)
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(b_lng - a_lng) / 2) ** 2
    return 12742 * math.asin(math.sqrt(h))

async def publish(order_id, event, data):
    await r.publish(f"order:{order_id}", json.dumps({"event": event, "data": data}, default=str))

async def rate_limit(key, limit, window=60):
    k = f"rl:{key}:{int(time.time() // window)}"
    n = await r.incr(k)
    if n == 1:
        await r.expire(k, window)
    if n > limit:
        raise AppError(429, "RATE_LIMITED", "Too many requests")
