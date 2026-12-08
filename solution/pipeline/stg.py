import json
from datetime import datetime, timezone

from psycopg.types.json import Json

from .contracts import as_utc, order_from


class StgProcessor:
    def __init__(self, warehouse, reference):
        self.warehouse = warehouse
        self.reference = reference

    def lookup(self, entity, source_id):
        value = self.reference.get(str(source_id))
        if value is None:
            raise LookupError(f"Missing {entity} in Valkey")
        return json.loads(value)

    def process(self, message, timestamp_ms):
        if message["object_type"] != "order":
            return None
        order_id, raw = order_from(message)
        sent_at = as_utc(message["sent_dttm"]) if message.get("sent_dttm") else (
            datetime.fromtimestamp(timestamp_ms / 1000, timezone.utc).replace(tzinfo=None)
            if timestamp_ms >= 0 else as_utc(raw["date"])
        )
        with self.warehouse() as db:
            db.execute(
                """
                INSERT INTO stg.order_events (object_id, object_type, sent_dttm, payload)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (object_id) DO UPDATE SET
                    object_type = EXCLUDED.object_type,
                    sent_dttm = EXCLUDED.sent_dttm,
                    payload = EXCLUDED.payload
                WHERE stg.order_events.sent_dttm <= EXCLUDED.sent_dttm
                """,
                (order_id, message["object_type"], sent_at, Json(message)),
            )

        user_id = raw["user"]["id"]
        restaurant_id = raw["restaurant"]["id"]
        user = self.lookup("user", user_id)
        restaurant = self.lookup("restaurant", restaurant_id)
        menu = {str(item["id"]): item for item in restaurant["menu"]}
        products = []
        for item in raw["order_items"]:
            product = menu[str(item["id"])]
            products.append({
                "id": item["id"],
                "name": product.get("name") or item["name"],
                "category": product["category"],
                "price": item["price"],
                "quantity": item["quantity"],
            })

        return {
            "object_id": order_id,
            "object_type": "order",
            "sent_dttm": sent_at.isoformat(),
            "payload": {
                "id": order_id,
                "date": raw["date"],
                "cost": raw["cost"],
                "payment": raw["payment"],
                "status": raw["final_status"],
                "restaurant": {"id": restaurant_id, "name": restaurant["name"]},
                "user": {
                    "id": user_id,
                    "name": user["name"],
                    "login": user.get("login", ""),
                },
                "products": products,
            },
        }
