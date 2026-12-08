import json
import logging
import os
import signal
import threading
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from confluent_kafka import Consumer, KafkaException, Producer
from redis import Redis

from .cdm import CdmProcessor
from .dds import DdsProcessor
from .stg import StgProcessor

LOG = logging.getLogger("order-pipeline")
CA_FILE = os.getenv("TLS_CA_FILE", "/etc/ssl/certs/ca-certificates.crt")


def postgres():
    sslmode = os.getenv("PGSSLMODE", "verify-full")
    return psycopg.connect(
        host=os.environ["PG_WAREHOUSE_HOST"],
        port=os.environ.get("PG_WAREHOUSE_PORT", "6432"),
        dbname=os.environ["PG_WAREHOUSE_DBNAME"],
        user=os.environ["PG_WAREHOUSE_USER"],
        password=os.environ["PG_WAREHOUSE_PASSWORD"],
        connect_timeout=5,
        sslmode=sslmode,
        sslrootcert=CA_FILE if sslmode in {"verify-ca", "verify-full"} else None,
        options="-c timezone=UTC -c statement_timeout=15000",
    )


def valkey():
    options = {
        "host": os.environ["VALKEY_HOST"],
        "port": int(os.environ.get("VALKEY_PORT", "6380")),
        "password": os.getenv("VALKEY_PASSWORD"),
        "socket_connect_timeout": 5,
        "socket_timeout": 5,
    }
    if os.getenv("VALKEY_TLS", "true").lower() == "true":
        options.update(ssl=True, ssl_cert_reqs="required", ssl_check_hostname=True, ssl_ca_certs=CA_FILE)
    return Redis(**options)


def kafka_config():
    protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    settings = {
        "bootstrap.servers": f'{os.environ["KAFKA_HOST"]}:{os.environ.get("KAFKA_PORT", "9091")}',
        "security.protocol": protocol,
    }
    if protocol == "SASL_SSL":
        settings.update({
            "ssl.ca.location": CA_FILE,
            "sasl.mechanism": "SCRAM-SHA-512",
            "sasl.username": os.environ["KAFKA_CONSUMER_USERNAME"],
            "sasl.password": os.environ["KAFKA_CONSUMER_PASSWORD"],
        })
    return settings


def publish(producer, topic, event):
    delivery_errors = []

    def delivered(error, message):
        if error is not None:
            delivery_errors.append(error)

    producer.produce(
        topic,
        key=str(event["object_id"]),
        value=json.dumps(event, ensure_ascii=False).encode(),
        on_delivery=delivered,
    )
    if producer.flush(15):
        raise TimeoutError("Kafka delivery did not finish")
    if delivery_errors:
        raise KafkaException(delivery_errors[0])


class HealthHandler(BaseHTTPRequestHandler):
    def __init__(self, ready, *args, **kwargs):
        self.ready = ready
        super().__init__(*args, **kwargs)

    def do_GET(self):
        if self.path not in {"/health", "/ready"}:
            self.send_error(404)
            return
        status = 200 if self.path == "/health" or self.ready.is_set() else 503
        self.send_response(status)
        self.end_headers()

    def log_message(self, format, *args):
        return


def run(stage):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    processor = {
        "stg": lambda: StgProcessor(postgres, valkey()),
        "dds": lambda: DdsProcessor(postgres),
        "cdm": lambda: CdmProcessor(postgres),
    }[stage]()
    settings = kafka_config()
    input_topic = os.environ["KAFKA_SOURCE_TOPIC"]
    output_topic = os.environ["KAFKA_DESTINATION_TOPIC"] if stage != "cdm" else None
    consumer = Consumer({
        **settings,
        "group.id": os.environ["KAFKA_CONSUMER_GROUP"],
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    producer = Producer({
        **settings, "enable.idempotence": True, "message.timeout.ms": 10000,
    }) if output_topic else None
    stop = threading.Event()
    ready = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *args: stop.set())

    consumer.subscribe([input_topic])
    with ThreadingHTTPServer(("0.0.0.0", 5000), partial(HealthHandler, ready)) as health:
        threading.Thread(target=health.serve_forever, daemon=True).start()
        LOG.info("Stage %s consuming %s", stage, input_topic)
        try:
            while not stop.is_set():
                message = consumer.poll(1)
                if message is None:
                    if consumer.assignment():
                        ready.set()
                    continue
                if message.error():
                    ready.clear()
                    LOG.warning("Kafka poll error: %s", message.error().name())
                    stop.wait(2)
                    continue

                # Retry this record in place so a later offset cannot skip it.
                delay = 1
                while not stop.is_set():
                    try:
                        result = processor.process(json.loads(message.value()), message.timestamp()[1])
                        if result is not None:
                            publish(producer, output_topic, result)
                        committed = consumer.commit(message=message, asynchronous=False)
                        for partition in committed:
                            if partition.error:
                                raise KafkaException(partition.error)
                        ready.set()
                        break
                    except Exception as error:
                        ready.clear()
                        LOG.warning(
                            "Stage %s retrying partition %d offset %d (%s)",
                            stage, message.partition(), message.offset(), type(error).__name__,
                        )
                        stop.wait(delay)
                        delay = min(delay * 2, 15)
        finally:
            ready.clear()
            consumer.close()
            health.shutdown()
