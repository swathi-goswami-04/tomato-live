"""Integration tests against a running server (EVAL_HOOKS=1, OFFER_TTL=2). Use a fresh database/Redis."""
import time, uuid
from concurrent.futures import ThreadPoolExecutor
import httpx, pytest
src = open("scripts/simulate.py").read().replace("asyncio.run(main())", "")
sim = {}; exec(src, sim)
h = httpx.Client(base_url=sim["BASE"], timeout=20)
H = sim["H"]

def setup(riders, cap=1, lat=None):
    near = {"lat": lat or (10 + (uuid.uuid4().int % 2000) / 100), "lng": 77.0}
    a = h.post("/api/eval/actors", json={"riders": riders, "restaurants": 1, "customers": 1,
                                         "near": near, "rider_capacity": cap}).json()
    for r in a["riders"]:
        h.post(f"/api/riders/{r['id']}/location", headers=H(r), json=near)
    return a

def ready_order(a):
    c, rest = a["customers"][0], a["restaurants"][0]
    o = h.post("/api/orders", headers=H(c) | {"Idempotency-Key": uuid.uuid4().hex},
               json={"restaurant_id": rest["id"], "total": 100}).json()
    assert h.post("/api/payments/webhook", **sim["signed"](o["id"], 100)).status_code == 200
    for s in ("ACCEPTED", "READY"):
        assert h.post(f"/api/orders/{o['id']}/status", headers=H(rest), json={"status": s}).status_code == 200
    return o["id"]

def offers(r):
    return h.get(f"/api/riders/{r['id']}/offers", headers=H(r)).json()["offers"]

def accept(r, offer):
    return h.post(f"/api/riders/{r['id']}/offers/{offer}/accept", headers=H(r))

def test_capacity_under_parallel_dispatch():
    a = setup(riders=1, cap=2)
    with ThreadPoolExecutor(6) as ex: list(ex.map(lambda _: ready_order(a), range(6)))
    time.sleep(1.5)
    assert 1 <= len(offers(a["riders"][0])) <= 2

def test_parallel_accept_is_idempotent():
    a = setup(riders=1); ready_order(a); time.sleep(.8)
    r = a["riders"][0]; offer = offers(r)[0]["offer_id"]
    with ThreadPoolExecutor(5) as ex: res = list(ex.map(lambda _: accept(r, offer).status_code, range(5)))
    assert res == [200] * 5

def test_late_accept_rejected_and_order_moves_on():
    a = setup(riders=2); ready_order(a); time.sleep(.8)
    first = next(r for r in a["riders"] if offers(r))
    old = offers(first)[0]["offer_id"]
    time.sleep(2.5)
    assert accept(first, old).status_code == 409
    other = next(r for r in a["riders"] if r != first)
    assert offers(other)

def test_idempotency_transitions_and_webhook():
    a = setup(riders=0)
    c, rest = a["customers"][0], a["restaurants"][0]
    hdr, body = H(c) | {"Idempotency-Key": "k1" + uuid.uuid4().hex}, {"restaurant_id": rest["id"], "total": 50}
    with ThreadPoolExecutor(5) as ex: ids = {x.json()["id"] for x in ex.map(lambda _: h.post("/api/orders", headers=hdr, json=body), range(5))}
    assert len(ids) == 1
    oid = ids.pop()
    move = lambda s: h.post(f"/api/orders/{oid}/status", headers=H(rest), json={"status": s}).status_code
    assert move("ACCEPTED") == 409 and move("READY") == 409
    ev = sim["signed"](oid, 50, uuid.uuid4().hex)
    forged = ev | {"headers": ev["headers"] | {"X-Signature": "t=1,v1=00"}}
    assert h.post("/api/payments/webhook", **forged).status_code == 401
    assert h.post("/api/payments/webhook", **ev).json() == {"ok": True}
    assert h.post("/api/payments/webhook", **ev).json()["duplicate"]
    assert move("ACCEPTED") == 200
    q = h.post("/api/support/ask", headers=H(c), json={"question": "where is my order?"}).json()
    assert "ACCEPTED" in q["answer"]
