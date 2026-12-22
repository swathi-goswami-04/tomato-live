# Tomato Live
Order dispatch and live tracking. FastAPI + Postgres + Redis, one deployable. API docs: `/docs`.

## Run
    docker compose up --build
    OFFER_TTL=2 docker compose up --build   # then: pytest tests -q
    python scripts/simulate.py              # 200 orders, 100 riders

Env: `DATABASE_URL REDIS_URL JWT_SECRET WEBHOOK_SECRET EVAL_HOOKS ADMIN_EMAIL ADMIN_PASSWORD ANTHROPIC_API_KEY`

## Layout
`core` (config, schema, auth), `main` (HTTP, SSE, webhook), `dispatch` (queue worker, offers), `support` (AI).

## Flow
PLACED → (payment webhook) → restaurant ACCEPTED → READY → queued → offer → rider accepts → PICKED_UP → DELIVERED.
Cancel: customer while PLACED; restaurant until ACCEPTED; admin until READY.

## Tracking (SSE)
`GET /api/orders/:id/track` with Bearer header (or `?token=` for EventSource).
Events: `snapshot`, `payment`, `status`, `assigned`, `location`. Updates carry `eta_seconds`.

## Double assignment
- Dispatch and accept run in a Postgres transaction that locks the order row, then the rider row.
- Rider load = active orders + unexpired pending offers, so an offer reserves capacity.
- A partial unique index allows only one pending offer per order.
- Dispatch uses SKIP LOCKED, so parallel workers pick different riders without waiting.

## Late accept
Expiry is checked against the database clock while holding the locks. A late accept gets 409 `OFFER_EXPIRED`,
whether or not the worker has already offered the order to someone else.

## Scaling location writes
A ping is one Redis round trip (GEOADD, ZADD, read active orders) and no Postgres. 1,000 riders pinging every 5 s
is only 200 writes/s. Beyond one node: more stateless API instances, then GEO keys sharded by city or zone.

## Trade-offs
The queue pops destructively; a job lost in a crash is re-queued by a sweeper that reads Postgres.
ETA is straight-line distance × 1.3 at 6 m/s. Delay reasons are rules; the LLM only phrases facts, and an answer
naming the wrong status is replaced by a template. No history of rider positions is kept.

## env.example
Name	        Value
DATABASE_URL	the Postgres internal URL
REDIS_URL	    the Key Value internal URL
JWT_SECRET	    any long random string
WEBHOOK_SECRET	whsec_aiopen_r2_test
EVAL_HOOKS	    1
ANTHROPIC_API_KEY	optional, for AI support answers
