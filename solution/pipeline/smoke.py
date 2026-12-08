"""Publish a small set of synthetic orders and verify the resulting warehouse rows."""

import json
import os
import secrets
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer

from .contracts import key
from .worker import kafka_config, postgres, publish, valkey


def run():
    reference = valkey()
    producer = Producer({
        **kafka_config(), "enable.idempotence": True, "message.timeout.ms": 10000,
    })
    topic = os.getenv("SMOKE_SOURCE_TOPIC", "order-service_orders")
    user_id, restaurant_id, first_product, second_product = (uuid4().hex for _ in range(4))
    category = f"Demo {restaurant_id[:8]}"
    items = [
        {"id": first_product, "name": "Soup", "category": category},
        {"id": second_product, "name": "Salad", "category": category},
    ]
    reference.mset({
        user_id: json.dumps({"id": user_id, "name": "Demo user", "login": "demo"}),
        restaurant_id: json.dumps({"id": restaurant_id, "name": "Demo kitchen", "menu": items}),
    })
    first_id = 1_000_000_000 + secrets.randbelow(999_999_998)
    cancelled_id, last_id = first_id + 1, first_id + 2
    now = datetime.now(timezone.utc).isoformat()

    def order(order_id, status, products):
        return {
            "object_id": order_id,
            "object_type": "order",
            "sent_dttm": now,
            "payload": {
                "date": now,
                "user": {"id": user_id},
                "restaurant": {"id": restaurant_id},
                "order_items": [
                    {"id": item["id"], "name": item["name"], "quantity": 3, "price": 100}
                    for item in products
                ],
                "cost": 300,
                "payment": 300 if status == "CLOSED" else 0,
                "final_status": status,
            },
        }

    first = order(first_id, "CLOSED", items)
    for event in (first, first, order(cancelled_id, "CANCELLED", items), order(last_id, "CLOSED", items[:1])):
        publish(producer, topic, event)

    ids = [first_id, cancelled_id, last_id]
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        with postgres() as connection:
            loaded = connection.execute(
                "SELECT count(*) FROM cdm.counted_orders WHERE order_id = ANY(%s)",
                ([first_id, last_id],),
            ).fetchone()[0]
        if loaded == 2:
            break
        time.sleep(2)
    else:
        raise TimeoutError(f"Pipeline did not process both closed orders {first_id} and {last_id}")

    with postgres() as connection:
        count = connection.execute(
            "SELECT count(*) FROM stg.order_events WHERE object_id = ANY(%s)", (ids,),
        ).fetchone()[0]
        if count != 3:
            raise AssertionError(f"Expected 3 STG orders, received {count}")
        state = connection.execute(
            """
            SELECT h.order_id, s.status FROM dds.h_order h
            JOIN dds.s_order_status s USING (h_order_pk)
            WHERE h.order_id = ANY(%s)
            ORDER BY h.order_id
            """,
            (ids,),
        ).fetchall()
        expected = [(first_id, "CLOSED"), (cancelled_id, "CANCELLED"), (last_id, "CLOSED")]
        if state != expected:
            raise AssertionError(f"DDS status/order mismatch: {state}")
        user_pk = key("user", user_id)
        products = dict(connection.execute(
            "SELECT product_id, order_cnt FROM cdm.user_product_counters WHERE user_id = %s",
            (user_pk,),
        ).fetchall())
        if products != {key("product", first_product): 2, key("product", second_product): 1}:
            raise AssertionError(f"Incorrect product counters: {products}")
        categories = connection.execute(
            "SELECT category_id, order_cnt FROM cdm.user_category_counters WHERE user_id = %s",
            (user_pk,),
        ).fetchall()
        if categories != [(key("category", category), 2)]:
            raise AssertionError(f"Incorrect category counters: {categories}")

    print("PASS: STG=3 orders, DDS=3 orders, CDM product counts=2 and 1, category count=2.")
    print("Duplicate delivery, quantity, and the cancelled order did not inflate counters.")


if __name__ == "__main__":
    run()
