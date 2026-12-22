"""200 orders, 100 moving riders against a live server; fails on double assignment or over-capacity."""
import asyncio, collections, hashlib, hmac, json, os, random, sys, time, uuid
import httpx

BASE = os.getenv("BASE_URL", "http://localhost:8000")
SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
ORDERS, RIDERS = int(os.getenv("ORDERS", "200")), int(os.getenv("RIDERS", "100"))
NEAR = {"lat": 13.0827, "lng": 80.2707}
H = lambda a: {"Authorization": f"Bearer {a['token']}"}

def signed(order_id, amount, event_id=None):
    raw = json.dumps({"id": event_id or uuid.uuid4().hex, "type": "payment.succeeded",
                      "data": {"order_id": order_id, "amount": amount}}).encode()
    t = int(time.time())
    sig = hmac.new(SECRET.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()
    return {"content": raw, "headers": {"X-Signature": f"t={t},v1={sig}", "Content-Type": "application/json"}}

async def main():
    async with httpx.AsyncClient(base_url=BASE, timeout=30, limits=httpx.Limits(max_connections=80)) as h:
        a = (await h.post("/api/eval/actors", json={"riders": RIDERS, "restaurants": 10, "customers": 50,
                                                    "near": NEAR, "rider_capacity": 2})).raise_for_status().json()
        done, assigned, held, peak, bad = set(), {}, collections.Counter(), [0], []
        ids = []

        async def rider(x):
            mine, last = [], 0
            while len(done) < ORDERS:
                if time.time() - last > 5:
                    await h.post(f"/api/riders/{x['id']}/location", headers=H(x), json={
                        k: v + random.uniform(-.01, .01) for k, v in NEAR.items()})
                    last = time.time()
                for f in (await h.get(f"/api/riders/{x['id']}/offers", headers=H(x))).json()["offers"]:
                    res = await h.post(f"/api/riders/{x['id']}/offers/{f['offer_id']}/accept", headers=H(x))
                    if res.status_code == 200:
                        if f["order_id"] in assigned: bad.append("double " + f["order_id"])
                        assigned[f["order_id"]] = x["id"]
                        held[x["id"]] += 1
                        peak[0] = max(peak[0], held[x["id"]])
                        mine.append((f["order_id"], time.time()))
                for oid, since in list(mine):
                    if time.time() - since > 3:   # hold for a while so capacity really matters
                        for s in ("PICKED_UP", "DELIVERED"):
                            if s == "DELIVERED": held[x["id"]] -= 1
                            (await h.post(f"/api/orders/{oid}/status", headers=H(x), json={"status": s})).raise_for_status()
                        mine.remove((oid, since)); done.add(oid)
                await asyncio.sleep(1)

        async def order(i):
            c, rest = random.choice(a["customers"]), random.choice(a["restaurants"])
            o = (await h.post("/api/orders", headers=H(c) | {"Idempotency-Key": uuid.uuid4().hex},
                              json={"restaurant_id": rest["id"], "total": 250})).raise_for_status().json()
            (await h.post("/api/payments/webhook", **signed(o["id"], 250))).raise_for_status()
            for s in ("ACCEPTED", "READY"):
                (await h.post(f"/api/orders/{o['id']}/status", headers=H(rest), json={"status": s})).raise_for_status()

        start = time.time()
        riders = [asyncio.create_task(rider(x)) for x in a["riders"]]
        await asyncio.gather(*(order(i) for i in range(ORDERS)))
        await asyncio.wait_for(asyncio.gather(*riders), 240)
        print(f"delivered={len(done)}/{ORDERS} peak_load={peak[0]} violations={len(bad)} secs={time.time()-start:.0f}")
        sys.exit(1 if bad or peak[0] > 2 or len(done) < ORDERS else 0)

asyncio.run(main())
