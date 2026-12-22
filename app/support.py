"""Support answers are grounded: facts come from the DB, the model only phrases them."""
import json, os, re, time
import httpx
from app import core

KEY = os.getenv("ANTHROPIC_API_KEY")
MODEL = os.getenv("SUPPORT_MODEL", "claude-haiku-5-5")
STATUSES = ["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]

def delay_reason(o):
    now = time.time()
    t = lambda k: o[k].timestamp() if o[k] else None
    if o["status"] == "CANCELLED": return "CANCELLED"
    if o["payment_status"] == "PENDING" and now - t("created_at") > 120: return "PAYMENT_PENDING"
    if o["paid_at"] and (t("accepted_at") or now) - t("paid_at") > 180: return "RESTAURANT_NOT_ACCEPTING"
    if o["accepted_at"] and (t("ready_at") or now) - t("accepted_at") > o["prep_minutes"] * 60: return "SLOW_PREPARATION"
    if o["ready_at"] and (t("assigned_at") or now) - t("ready_at") > 120: return "NO_RIDER_AVAILABLE"
    if o["assigned_at"] and (t("picked_up_at") or now) - t("assigned_at") > 600: return "SLOW_PICKUP"
    if o["picked_up_at"] and (t("delivered_at") or now) - t("picked_up_at") > 1800: return "SLOW_DELIVERY"
    return "NO_DELAY_DETECTED"

def template(f):
    s = f"Order {f['order_id']} is {f['status']}; payment is {f['payment_status']}."
    if f["eta_seconds"] is not None:
        s += f" Estimated arrival in about {max(1, round(f['eta_seconds'] / 60))} min."
    return s + f" Delay check: {f['delay_reason'].replace('_', ' ').lower()}."

def grounded(text, f):
    said = {s for s in STATUSES if re.search(rf"\b{s}\b", text)}
    return f["status"] in said and said <= {f["status"]}

async def answer(question, facts):
    if not KEY:
        return template(facts), "template"
    tool = {"name": "get_order", "description": "Read the real current state of the customer's order.",
            "input_schema": {"type": "object", "properties": {}}}
    body = {"model": MODEL, "max_tokens": 400, "tools": [tool],
            "system": "You are Tomato support. Use only get_order results. State the status exactly as written "
                      "in capitals, and mention no other status word in capitals. Never guess.",
            "messages": [{"role": "user", "content": question}]}
    headers = {"x-api-key": KEY, "anthropic-version": "2023-06-01"}
    try:
        async with httpx.AsyncClient(timeout=15, headers=headers) as h:
            async def call(extra):
                res = await h.post("https://api.anthropic.com/v1/messages", json={**body, **extra})
                res.raise_for_status()
                return res.json()
            first = await call({"tool_choice": {"type": "tool", "name": "get_order"}})
            use = next(b for b in first["content"] if b["type"] == "tool_use")
            body["messages"] += [{"role": "assistant", "content": first["content"]},
                {"role": "user", "content": [{"type": "tool_result", "tool_use_id": use["id"],
                                              "content": json.dumps(facts)}]}]
            final = await call({})
            text = "".join(b.get("text", "") for b in final["content"])
        return (text, "llm") if grounded(text, facts) else (template(facts), "template")
    except (httpx.HTTPError, StopIteration, KeyError):
        return template(facts), "template"
