import asyncio, hashlib, hmac, json, os, random, time
from contextlib import asynccontextmanager
from typing import Literal
from fastapi import Depends, FastAPI, Header, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field
from starlette.exceptions import HTTPException
from app import core, dispatch, support
from app.core import AppError, auth, km, new_id, publish

@asynccontextmanager
async def lifespan(app):
    await core.connect()
    if os.getenv("ADMIN_EMAIL") and os.getenv("ADMIN_PASSWORD"):
        await core.db.execute("INSERT INTO users(id,role,email,pw) VALUES($1,'admin',$2,$3) ON CONFLICT DO NOTHING",
            new_id("adm"), os.environ["ADMIN_EMAIL"], core.hash_pw(os.environ["ADMIN_PASSWORD"]))
    tasks = [asyncio.create_task(dispatch.worker()) for _ in range(int(os.getenv("WORKERS", "8")))]
    tasks.append(asyncio.create_task(dispatch.sweeper()))
    yield
    for t in tasks: t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await core.close()

app = FastAPI(title="Tomato Live", lifespan=lifespan)

def error(status, code, message, details=None):
    return JSONResponse({"error": {"code": code, "message": message, "details": details}}, status)

@app.exception_handler(AppError)
async def on_app_error(_, e): return error(e.status, e.code, e.message, e.details)
@app.exception_handler(RequestValidationError)
async def on_invalid(_, e):
    return error(422, "VALIDATION_ERROR", "Invalid request",
                 [{"field": ".".join(map(str, x["loc"])), "message": x["msg"]} for x in e.errors()])
@app.exception_handler(HTTPException)
async def on_http(_, e): return error(e.status_code, "HTTP_ERROR", str(e.detail))
@app.exception_handler(Exception)
async def on_crash(_, e): return error(500, "INTERNAL", "Something went wrong")

class Point(BaseModel):
    lat: float = Field(ge=-85, le=85)
    lng: float = Field(ge=-180, le=180)
class Register(BaseModel):
    email: str = Field(pattern=r"^[^@\s]+@[^@\s]+$", max_length=200)
    password: str = Field(min_length=8, max_length=100)
    role: Literal["customer", "restaurant", "rider"]
    location: Point | None = None
class Login(BaseModel):
    email: str
    password: str
class Item(BaseModel):
    name: str = "item"
    qty: int = Field(1, ge=1, le=100)
    price: float = Field(0, ge=0, le=100000)
class NewOrder(BaseModel):
    restaurant_id: str
    items: list[Item] = []
    total: float | None = Field(None, ge=0, le=1000000)
    drop: Point | None = None
    prep_minutes: int = Field(15, ge=1, le=120)
class Status(BaseModel):
    status: Literal["ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]
class Actors(BaseModel):
    riders: int = Field(0, ge=0, le=1000)
    restaurants: int = Field(0, ge=0, le=1000)
    customers: int = Field(0, ge=0, le=1000)
    near: Point
    rider_capacity: int = Field(2, ge=1, le=10)
class Question(BaseModel):
    question: str = Field(min_length=1, max_length=500)
    order_id: str | None = None

@app.get("/health")
async def health(): return {"ok": True}

@app.post("/api/auth/register", status_code=201)
async def register(b: Register):
    uid, p = new_id(b.role[:3]), b.location
    if b.role == "restaurant" and not p:
        raise AppError(422, "VALIDATION_ERROR", "Restaurants need a location")
    ok = await core.db.fetchval("INSERT INTO users(id,role,email,pw,lat,lng) VALUES($1,$2,$3,$4,$5,$6) "
        "ON CONFLICT DO NOTHING RETURNING id", uid, b.role, b.email.lower(), core.hash_pw(b.password),
        p and p.lat, p and p.lng)
    if not ok: raise AppError(409, "EMAIL_TAKEN", "Email already registered")
    return {"id": uid, "token": core.make_token(uid, b.role)}

@app.post("/api/auth/login")
async def login(b: Login, req: Request):
    await core.rate_limit(f"login:{req.client.host}", 30)
    u = await core.db.fetchrow("SELECT * FROM users WHERE email=$1", b.email.lower())
    if not u or not core.check_pw(b.password, u["pw"]):
        raise AppError(401, "BAD_CREDENTIALS", "Wrong email or password")
    return {"id": u["id"], "token": core.make_token(u["id"], u["role"])}

@app.post("/api/eval/actors")
async def actors(b: Actors):
    if not core.EVAL_HOOKS: raise AppError(404, "NOT_FOUND", "Not enabled")
    out, rows = {}, []
    for role, n in [("rider", b.riders), ("restaurant", b.restaurants), ("customer", b.customers)]:
        out[role + "s"] = []
        for _ in range(n):
            uid = new_id(role[:3])
            rows.append((uid, role, b.rider_capacity, b.near.lat + random.uniform(-.005, .005),
                         b.near.lng + random.uniform(-.005, .005)))
            a = {"id": uid, "token": core.make_token(uid, role)}
            if role == "rider": a["capacity"] = b.rider_capacity
            out[role + "s"].append(a)
    await core.db.executemany("INSERT INTO users(id,role,capacity,lat,lng) VALUES($1,$2,$3,$4,$5)", rows)
    return out

# ---------- orders ----------
def view(o):
    d = dict(o)
    d.pop("idem_key"); d.pop("req_hash")
    d["total"], d["items"] = float(d["total"]), json.loads(d["items"])
    return d

async def load_order(order_id, user):
    o = await core.db.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
    mine = o and (user["role"] == "admin" or user["sub"] == o[{"customer": "customer_id",
        "restaurant": "restaurant_id", "rider": "rider_id"}[user["role"]]])
    if not mine: raise AppError(404, "NOT_FOUND", "Order not found")
    return o

async def eta(o):
    if o["status"] in ("DELIVERED", "CANCELLED"): return None
    rest = await core.db.fetchrow("SELECT lat,lng FROM users WHERE id=$1", o["restaurant_id"])
    travel = lambda a, b, c, d: km(a, b, c, d) * 1.3 / 6 * 1000   # road factor 1.3, 6 m/s
    pos = (await core.r.geopos("riders:geo", o["rider_id"]))[0] if o["rider_id"] else None
    if o["status"] == "PICKED_UP":
        lng, lat = pos or (rest["lng"], rest["lat"])
        return round(travel(lat, lng, o["lat"], o["lng"]))
    prep = 0 if o["status"] == "READY" else o["prep_minutes"] * 60
    if o["accepted_at"] and prep:
        prep = max(0, prep - (time.time() - o["accepted_at"].timestamp()))
    to_rest = travel(pos[1], pos[0], rest["lat"], rest["lng"]) if pos else 300
    return round(max(prep, to_rest) + travel(rest["lat"], rest["lng"], o["lat"], o["lng"]))

@app.post("/api/orders", status_code=201)
async def create_order(b: NewOrder, response: Response, user=Depends(auth("customer")),
                       idempotency_key: str = Header(min_length=1, max_length=200)):
    digest = hashlib.sha256(json.dumps(b.model_dump(), sort_keys=True).encode()).hexdigest()
    rest = await core.db.fetchrow("SELECT * FROM users WHERE id=$1 AND role='restaurant'", b.restaurant_id)
    if not rest: raise AppError(422, "UNKNOWN_RESTAURANT", "Restaurant not found")
    me = await core.db.fetchrow("SELECT lat,lng FROM users WHERE id=$1", user["sub"])
    drop = b.drop or (Point(lat=me["lat"], lng=me["lng"]) if me["lat"] is not None
                      else Point(lat=rest["lat"] + .01, lng=rest["lng"] + .01))
    total = b.total
    if total is None:
        total = sum(i.price * i.qty for i in b.items) or 100
    o = await core.db.fetchrow(
        "INSERT INTO orders(id,customer_id,restaurant_id,total,items,lat,lng,prep_minutes,idem_key,req_hash) "
        "VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT (customer_id,idem_key) DO NOTHING RETURNING *",
        new_id("ord"), user["sub"], b.restaurant_id, round(total, 2), json.dumps([i.model_dump() for i in b.items]),
        drop.lat, drop.lng, b.prep_minutes, idempotency_key, digest)
    if not o:
        o = await core.db.fetchrow("SELECT * FROM orders WHERE customer_id=$1 AND idem_key=$2",
                                   user["sub"], idempotency_key)
        if o["req_hash"] != digest:
            raise AppError(409, "IDEMPOTENCY_CONFLICT", "Key already used with a different body")
        response.status_code = 200
    return view(o)

@app.get("/api/orders/{order_id}")
async def get_order(order_id: str, user=Depends(auth())):
    o = await load_order(order_id, user)
    return view(o) | {"eta_seconds": await eta(o)}

FLOW = {  # target: (allowed from, allowed roles, timestamp column)
    "ACCEPTED": (["PLACED"], ["restaurant"], "accepted_at"),
    "READY": (["ACCEPTED"], ["restaurant"], "ready_at"),
    "PICKED_UP": (["READY"], ["rider"], "picked_up_at"),
    "DELIVERED": (["PICKED_UP"], ["rider"], "delivered_at"),
    "CANCELLED": (["PLACED", "ACCEPTED", "READY"], ["customer", "restaurant", "admin"], "cancelled_at")}
CANCEL_FROM = {"customer": ["PLACED"], "restaurant": ["PLACED", "ACCEPTED"], "admin": ["PLACED", "ACCEPTED", "READY"]}

@app.post("/api/orders/{order_id}/status")
async def set_status(order_id: str, b: Status, user=Depends(auth())):
    froms, roles, column = FLOW[b.status]
    await load_order(order_id, user)
    if user["role"] not in roles and not (user["role"] == "admin" and b.status != "CANCELLED"):
        raise AppError(403, "FORBIDDEN", f"Your role cannot set {b.status}")
    async with core.db.acquire() as c, c.transaction():
        o = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
        if b.status == "CANCELLED": froms = CANCEL_FROM[user["role"]]
        if o["status"] not in froms:
            raise AppError(409, "ILLEGAL_TRANSITION", f"Cannot go from {o['status']} to {b.status}")
        if b.status == "ACCEPTED" and o["payment_status"] != "PAID":
            raise AppError(409, "PAYMENT_REQUIRED", "Order is not paid yet")
        if b.status == "PICKED_UP" and not o["rider_id"]:
            raise AppError(409, "NO_RIDER", "No rider assigned")
        o = await c.fetchrow(f"UPDATE orders SET status=$1, {column}=now() WHERE id=$2 RETURNING *", b.status, order_id)
        if b.status == "CANCELLED":
            await c.execute("UPDATE offers SET status='void' WHERE order_id=$1 AND status='pending'", order_id)
            if o["payment_status"] == "PAID":
                o = await c.fetchrow("UPDATE orders SET payment_status='REFUND_DUE' WHERE id=$1 RETURNING *", order_id)
    if b.status == "READY": await dispatch.enqueue(order_id)
    if b.status in ("DELIVERED", "CANCELLED") and o["rider_id"]:
        await core.r.srem(f"rider:{o['rider_id']}:orders", order_id)
    await publish(order_id, "status", {"order_id": order_id, "status": b.status, "eta_seconds": await eta(o)})
    return view(o)

# ---------- riders ----------
def me_only(rider_id, user):
    if user["sub"] != rider_id: raise AppError(403, "FORBIDDEN", "Not your rider account")

@app.post("/api/riders/{rider_id}/location")
async def location(rider_id: str, p: Point, user=Depends(auth("rider"))):
    me_only(rider_id, user)   # hot path: JWT + Redis only, no Postgres
    pipe = core.r.pipeline(transaction=True)
    pipe.geoadd("riders:geo", (p.lng, p.lat, rider_id))
    pipe.zadd("riders:seen", {rider_id: time.time()})
    pipe.smembers(f"rider:{rider_id}:orders")
    for order_id in (await pipe.execute())[2]:
        await publish(order_id, "location", {"order_id": order_id, "lat": p.lat, "lng": p.lng})
    return {"ok": True}

@app.get("/api/riders/{rider_id}/offers")
async def offers(rider_id: str, user=Depends(auth("rider"))):
    me_only(rider_id, user)
    rows = await core.db.fetch("SELECT id AS offer_id, order_id, expires_at FROM offers WHERE rider_id=$1 "
                               "AND status='pending' AND expires_at > now()", rider_id)
    return {"offers": [dict(x) for x in rows]}

@app.post("/api/riders/{rider_id}/offers/{offer_id}/accept")
async def accept(rider_id: str, offer_id: str, user=Depends(auth("rider"))):
    me_only(rider_id, user)
    return {"ok": True, "order_id": await dispatch.accept(rider_id, offer_id)}

# ---------- tracking ----------
@app.get("/api/orders/{order_id}/track")
async def track(order_id: str, user=Depends(auth())):
    await load_order(order_id, user)
    async def stream():
        sse = lambda e, d: f"event: {e}\ndata: {json.dumps(d, default=str)}\n\n"
        sub = core.r.pubsub()
        await sub.subscribe(f"order:{order_id}")   # subscribe BEFORE the snapshot so nothing is lost
        try:
            o = await load_order(order_id, user)
            yield sse("snapshot", view(o) | {"eta_seconds": await eta(o)})
            beat = time.time()
            while o["status"] not in ("DELIVERED", "CANCELLED"):
                m = await sub.get_message(ignore_subscribe_messages=True, timeout=1)
                if m:
                    msg = json.loads(m["data"])
                    o = await load_order(order_id, user)
                    yield sse(msg["event"], msg["data"] | {"status": o["status"], "eta_seconds": await eta(o)})
                elif time.time() - beat > 15:
                    beat = time.time()
                    yield ": keep-alive\n\n"
        finally:
            await sub.aclose()
    return StreamingResponse(stream(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

# ---------- payments ----------
@app.post("/api/payments/webhook")
async def webhook(req: Request, x_signature: str = Header("")):
    raw = await req.body()
    try:
        parts = dict(p.split("=", 1) for p in x_signature.split(","))
        t = int(parts["t"])
        expected = hmac.new(core.WEBHOOK_SECRET.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
        valid = hmac.compare_digest(expected.encode(), parts["v1"].encode())
    except (ValueError, KeyError):
        valid = False
    if not valid: raise AppError(401, "BAD_SIGNATURE", "Signature verification failed")
    if abs(time.time() - t) > 300: raise AppError(401, "STALE_SIGNATURE", "Timestamp outside tolerance")
    try:
        ev = json.loads(raw)
        event_id, kind = str(ev["id"]), ev["type"]
        order_id, amount = str(ev["data"]["order_id"]), float(ev["data"]["amount"])
    except (ValueError, KeyError, TypeError):
        raise AppError(422, "VALIDATION_ERROR", "Malformed event")
    if kind != "payment.succeeded": return {"ok": True, "ignored": True}
    async with core.db.acquire() as c, c.transaction():   # event record and effect commit together
        if not await c.fetchval("INSERT INTO webhook_events(id) VALUES($1) ON CONFLICT DO NOTHING RETURNING id", event_id):
            return {"ok": True, "duplicate": True}
        o = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
        if not o: raise AppError(404, "NOT_FOUND", "Order not found")
        if abs(float(o["total"]) - amount) > 0.001:
            raise AppError(422, "AMOUNT_MISMATCH", "Amount does not match order total")
        if o["payment_status"] == "PENDING":
            state = "REFUND_DUE" if o["status"] == "CANCELLED" else "PAID"
            await c.execute("UPDATE orders SET payment_status=$1, paid_at=now() WHERE id=$2", state, order_id)
    await publish(order_id, "payment", {"order_id": order_id})
    return {"ok": True}

# ---------- support ----------
@app.post("/api/support/ask")
async def ask(q: Question, user=Depends(auth("customer"))):
    await core.rate_limit(f"support:{user['sub']}", 20)
    order_id = q.order_id or await core.db.fetchval(
        "SELECT id FROM orders WHERE customer_id=$1 ORDER BY created_at DESC LIMIT 1", user["sub"])
    if not order_id: return {"answer": "I could not find any order on your account.", "facts": None}
    o = await load_order(order_id, user)
    facts = {"order_id": o["id"], "status": o["status"], "payment_status": o["payment_status"],
             "rider_assigned": bool(o["rider_id"]), "eta_seconds": await eta(o),
             "delay_reason": support.delay_reason(o)}
    text, source = await support.answer(q.question, facts)
    return {"answer": text, "source": source, "facts": facts}

@app.get("/api/ops/delays")
async def delays(user=Depends(auth("admin"))):
    rows = await core.db.fetch("SELECT * FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED') ORDER BY created_at")
    return {"orders": [{"order_id": o["id"], "status": o["status"], "reason": support.delay_reason(o)} for o in rows]}
