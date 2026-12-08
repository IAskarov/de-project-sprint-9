from pathlib import Path

from .worker import postgres


if __name__ == "__main__":
    with postgres() as connection:
        connection.execute(Path("/schema/schema.sql").read_text())
    print("Warehouse schemas are ready.")
