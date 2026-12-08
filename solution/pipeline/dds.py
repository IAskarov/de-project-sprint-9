from datetime import datetime, timezone
from decimal import Decimal

from psycopg import sql

from .contracts import as_utc, fingerprint, key, order_from

SOURCE = "orders-system-kafka"


def insert_row(db, table, row):
    statement = sql.SQL("INSERT INTO dds.{} ({}) VALUES ({}) ON CONFLICT DO NOTHING").format(
        sql.Identifier(table),
        sql.SQL(", ").join(map(sql.Identifier, row)),
        sql.SQL(", ").join(sql.Placeholder() for _ in row),
    )
    db.execute(statement, tuple(row.values()))


class DdsRepository:
    def __init__(self, db):
        self.db = db
        self.load_dt = datetime.now(timezone.utc).replace(tzinfo=None)

    def claim(self, event_id):
        return self.db.execute(
            "INSERT INTO dds.processed_events (event_id) VALUES (%s) ON CONFLICT DO NOTHING",
            (event_id,),
        ).rowcount == 1

    def hub(self, entity, source_id, **attributes):
        pk = key(entity, source_id)
        natural_column = "category_name" if entity == "category" else f"{entity}_id"
        insert_row(self.db, f"h_{entity}", {
            f"h_{entity}_pk": pk,
            natural_column: source_id,
            **attributes,
            "load_dt": self.load_dt,
            "load_src": SOURCE,
        })
        return pk

    def link(self, first, first_pk, second, second_pk):
        name = f"{first}_{second}"
        insert_row(self.db, f"l_{name}", {
            f"hk_{name}_pk": key(name, str(first_pk), str(second_pk)),
            f"h_{first}_pk": first_pk,
            f"h_{second}_pk": second_pk,
            "load_dt": self.load_dt,
            "load_src": SOURCE,
        })

    def satellite(self, entity, pk, label, **attributes):
        name = f"{entity}_{label}"
        parent = f"h_{entity}_pk"
        hash_column = f"hk_{name}_hashdiff"
        hashdiff = key(name, str(pk), *(str(value) for value in attributes.values()))
        latest = self.db.execute(
            sql.SQL("SELECT {} FROM dds.{} WHERE {} = %s ORDER BY load_dt DESC LIMIT 1").format(
                sql.Identifier(hash_column), sql.Identifier(f"s_{name}"), sql.Identifier(parent),
            ),
            (pk,),
        ).fetchone()
        if latest and latest[0] == hashdiff:
            return
        insert_row(self.db, f"s_{name}", {
            parent: pk,
            **attributes,
            "load_dt": self.load_dt,
            "load_src": SOURCE,
            hash_column: hashdiff,
        })


class DdsProcessor:
    def __init__(self, warehouse):
        self.warehouse = warehouse

    def process(self, message, timestamp_ms):
        if message.get("object_type", "order") != "order":
            return None
        order_id, order = order_from(message)
        user = order["user"]
        restaurant = order["restaurant"]
        user_id = str(user["id"])
        restaurant_id = str(restaurant["id"])
        user_pk = key("user", user_id)
        products = {}
        categories = {}
        for item in order["products"]:
            product_pk = key("product", str(item["id"]))
            category_pk = key("category", item["category"])
            products[str(product_pk)] = item["name"]
            categories[str(category_pk)] = item["category"]

        event_id = fingerprint(message)
        with self.warehouse() as db:
            repository = DdsRepository(db)
            if repository.claim(event_id):
                self.load_order(repository, order_id, order, user_id, restaurant_id)

        return {
            "object_id": order_id,
            "object_type": "order_counters",
            "payload": {
                "user_id": str(user_pk),
                "status": order["status"],
                "products": [{"id": pk, "name": name} for pk, name in products.items()],
                "categories": [{"id": pk, "name": name} for pk, name in categories.items()],
            },
        }

    @staticmethod
    def load_order(repository, order_id, order, user_id, restaurant_id):
        user = order["user"]
        restaurant = order["restaurant"]
        user_pk = repository.hub("user", user_id)
        restaurant_pk = repository.hub("restaurant", restaurant_id)
        order_pk = repository.hub("order", order_id, order_dt=as_utc(order["date"]))
        repository.link("order", order_pk, "user", user_pk)
        repository.satellite("user", user_pk, "names", username=user["name"], userlogin=user.get("login", ""))
        repository.satellite("restaurant", restaurant_pk, "names", name=restaurant["name"])
        repository.satellite(
            "order", order_pk, "cost",
            cost=Decimal(str(order["cost"])), payment=Decimal(str(order["payment"])),
        )
        repository.satellite("order", order_pk, "status", status=order["status"])
        for item in order["products"]:
            product_pk = repository.hub("product", str(item["id"]))
            category_pk = repository.hub("category", item["category"])
            repository.link("order", order_pk, "product", product_pk)
            repository.link("product", product_pk, "restaurant", restaurant_pk)
            repository.link("product", product_pk, "category", category_pk)
            repository.satellite("product", product_pk, "names", name=item["name"])
