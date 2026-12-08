import hashlib
import json
from datetime import datetime, timezone
from uuid import NAMESPACE_URL, uuid5


def as_utc(value):
    dt = datetime.fromisoformat(value)
    return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def fingerprint(event):
    return hashlib.sha256(canonical(event).encode()).hexdigest()


def key(entity, *values):
    return uuid5(NAMESPACE_URL, "sprint9:orders:" + canonical([entity, *values]))


def order_from(message):
    order = message.get("payload", message)
    order_id = int(order.get("id", message.get("object_id")))
    if "object_id" in message and int(message["object_id"]) != order_id:
        raise ValueError("order ID disagrees with event envelope")
    return order_id, order
