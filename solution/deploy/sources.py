"""Private, single-node source services for a quota-limited training deployment."""

import os

from kubernetes import resource

KAFKA_SETTINGS = {
    "KAFKA_NODE_ID": "1",
    "KAFKA_PROCESS_ROLES": "broker,controller",
    "KAFKA_LISTENERS": "BROKER://:29092,CONTROLLER://:29093",
    "KAFKA_ADVERTISED_LISTENERS": "BROKER://kafka.sprint9.svc.cluster.local:29092",
    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
    "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
    "KAFKA_INTER_BROKER_LISTENER_NAME": "BROKER",
    "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:29093",
    "KAFKA_LOG_DIRS": "/var/lib/kafka/data/logs",
    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "1",
    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
    "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "1",
    "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": "0",
    "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false",
    "KAFKA_HEAP_OPTS": "-Xms256m -Xmx512m",
    "KAFKA_LOG_RETENTION_HOURS": "72",
}


def source_service(name, port):
    return resource("Service", name, spec={
        "selector": {"app": name},
        "ports": [{"port": port, "targetPort": port}],
    })


def stateful_source(name, image, port, user, path, storage_size, settings, command=None):
    labels = {"app": name}
    container = {
        "name": name,
        "image": image,
        "env": settings,
        "ports": [{"containerPort": port}],
        "readinessProbe": {"tcpSocket": {"port": port}, "periodSeconds": 5},
        "resources": {"requests": {"cpu": "100m", "memory": "128Mi" if name == "valkey" else "750Mi"}},
        "volumeMounts": [{"name": "data", "mountPath": path}],
    }
    if command:
        container["command"] = command
    claim = {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": storage_size}}}
    storage_class = os.getenv("K8S_SOURCE_STORAGE_CLASS")
    if storage_class:
        claim["storageClassName"] = storage_class
    return resource("StatefulSet", name, api="apps/v1", spec={
        "serviceName": name,
        "replicas": 1,
        "selector": {"matchLabels": labels},
        "template": {"metadata": {"labels": labels}, "spec": {
            "automountServiceAccountToken": False,
            "securityContext": {"runAsUser": user, "runAsNonRoot": True, "fsGroup": user},
            "containers": [container],
        }},
        "volumeClaimTemplates": [{"metadata": {"name": "data"}, "spec": claim}],
    })


def sources(registry):
    kafka_image = f"{registry}/lab-kafka:4.4.0"
    valkey_image = f"{registry}/lab-valkey:8.1"
    yield source_service("kafka", 29092)
    yield source_service("valkey", 6379)
    yield stateful_source("kafka", kafka_image, 29092, 1000, "/var/lib/kafka/data", "4Gi",
                          [{"name": name, "value": value} for name, value in KAFKA_SETTINGS.items()])
    yield stateful_source("valkey", valkey_image, 6379, 999, "/data", "1Gi", [{
        "name": "VALKEY_PASSWORD",
        "valueFrom": {"secretKeyRef": {"name": "valkey-auth", "key": "VALKEY_PASSWORD"}},
    }], ["sh", "-ec", 'exec valkey-server --dir /data --appendonly yes --requirepass "$VALKEY_PASSWORD"'])


def create_topics(kubectl):
    for topic in ("order-service_orders", "stg-service-orders", "dds-service-orders"):
        kubectl("-n", "sprint9", "exec", "statefulset/kafka", "--",
                "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:29092",
                "--create", "--if-not-exists", "--topic", topic, "--partitions", "1",
                "--replication-factor", "1")
