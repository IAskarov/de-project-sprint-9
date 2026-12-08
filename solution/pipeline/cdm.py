from psycopg import sql


def increment(db, entity, user_id, items):
    id_col = sql.Identifier(f"{entity}_id")
    name_col = sql.Identifier(f"{entity}_name")
    statement = sql.SQL("""
        INSERT INTO cdm.{} AS counters (user_id, {}, {}, order_cnt)
        VALUES (%s, %s, %s, 1)
        ON CONFLICT (user_id, {}) DO UPDATE SET
            {} = EXCLUDED.{},
            order_cnt = counters.order_cnt + 1
        """).format(sql.Identifier(f"user_{entity}_counters"), id_col, name_col, id_col, name_col, name_col)
    names = {item["id"]: item["name"] for item in items}
    for item_id, name in sorted(names.items()):
        db.execute(statement, (user_id, item_id, name))


class CdmProcessor:
    def __init__(self, warehouse):
        self.warehouse = warehouse

    def process(self, message, timestamp_ms):
        if message["object_type"] != "order_counters":
            raise ValueError("Unexpected CDM event type")
        payload = message["payload"]
        if payload["status"] != "CLOSED":
            return None
        with self.warehouse() as db:
            claimed = db.execute(
                "INSERT INTO cdm.counted_orders (order_id) VALUES (%s) ON CONFLICT DO NOTHING",
                (int(message["object_id"]),),
            ).rowcount
            if claimed:
                increment(db, "product", payload["user_id"], payload["products"])
                increment(db, "category", payload["user_id"], payload["categories"])
        return None
