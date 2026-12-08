"""Deploy the pipeline and run the warehouse migration on the selected cluster."""

import argparse
import json
import os
import subprocess
from pathlib import Path
from uuid import uuid4

NAMESPACE = "sprint9"
ROOT = Path(__file__).resolve().parents[1]
POD_CONTEXT = {"runAsNonRoot": True, "runAsUser": 10001, "seccompProfile": {"type": "RuntimeDefault"}}
CONTAINER_CONTEXT = {
    "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]},
}
STAGES = {
    "stg": ("order-service_orders", "stg-service-orders"),
    "dds": ("stg-service-orders", "dds-service-orders"),
    "cdm": ("dds-service-orders", None),
}


def resource(kind, name, api="v1", **fields):
    metadata = {"name": name}
    if kind != "Namespace":
        metadata["namespace"] = NAMESPACE
    return {"apiVersion": api, "kind": kind, "metadata": metadata, **fields}


def bundle(objects):
    return json.dumps({"apiVersion": "v1", "kind": "List", "items": objects})


def stage_container(stage):
    source, destination = STAGES[stage]
    config = ["warehouse-connection", "kafka-connection"]
    secrets = ["warehouse-auth", f"kafka-{stage}-auth"]
    if stage == "stg":
        config.append("valkey-connection")
        secrets.append("valkey-auth")
    environment = [
        {"name": "KAFKA_SOURCE_TOPIC", "value": source},
        {"name": "KAFKA_CONSUMER_GROUP", "value": f"sprint9-{stage}"},
        {"name": "TLS_CA_FILE", "value": "/tls/ca.pem"},
    ]
    if destination:
        environment.append({"name": "KAFKA_DESTINATION_TOPIC", "value": destination})
    return {
        "name": stage,
        "image": f'{os.environ["REGISTRY_PATH"]}/sprint9-{stage}:{os.environ["IMAGE_TAG"]}',
        "env": environment,
        "envFrom": [
            *[{"configMapRef": {"name": name}} for name in config],
            *[{"secretRef": {"name": name}} for name in secrets],
        ],
        "volumeMounts": [{"name": "ca", "mountPath": "/tls", "readOnly": True}],
        "securityContext": CONTAINER_CONTEXT,
        "resources": {
            "requests": {"cpu": "50m", "memory": "96Mi"},
            "limits": {"cpu": "500m", "memory": "256Mi"},
        },
    }


def pod_spec(container, volumes=(), restart="Always"):
    return {
        "automountServiceAccountToken": False,
        "securityContext": POD_CONTEXT,
        "terminationGracePeriodSeconds": 45,
        "restartPolicy": restart,
        "containers": [container],
        "volumes": [{"name": "ca", "configMap": {"name": "sprint9-tls"}}, *volumes],
    }


def deployment(stage):
    container = stage_container(stage)
    container["ports"] = [{"name": "http", "containerPort": 5000}]
    container["livenessProbe"] = {"httpGet": {"path": "/health", "port": "http"}, "periodSeconds": 10}
    container["readinessProbe"] = {"httpGet": {"path": "/ready", "port": "http"}, "periodSeconds": 5}
    labels = {"app.kubernetes.io/name": f"sprint9-{stage}"}
    return resource("Deployment", stage, api="apps/v1", spec={
        "replicas": 1,
        "strategy": {"type": "Recreate"},
        "selector": {"matchLabels": labels},
        "template": {"metadata": {"labels": labels}, "spec": pod_spec(container)},
    })


def job(name, module, stage="stg", migration=False):
    container = stage_container(stage)
    container["command"] = ["python", "-m", module]
    volumes = []
    if migration:
        container["envFrom"] = container["envFrom"][:1] + [{"secretRef": {"name": "warehouse-auth"}}]
        container["volumeMounts"].append({"name": "schema", "mountPath": "/schema", "readOnly": True})
        volumes.append({"name": "schema", "configMap": {"name": "warehouse-schema"}})
    return resource("Job", name, api="batch/v1", spec={
        "activeDeadlineSeconds": 240,
        "backoffLimit": 0,
        "ttlSecondsAfterFinished": 900,
        "template": {"spec": pod_spec(container, volumes, restart="Never")},
    })


def setting(kind, name, keys):
    field = "data" if kind == "ConfigMap" else "stringData"
    return resource(kind, name, **{field: {key: os.environ[key] for key in keys}})


def configuration():
    yield resource("ConfigMap", "sprint9-tls", data={"ca.pem": Path(os.environ["TLS_CA_FILE"]).read_text()})
    yield resource("ConfigMap", "warehouse-schema", data={"schema.sql": (ROOT / "schema.sql").read_text()})
    yield setting("ConfigMap", "warehouse-connection", ["PG_WAREHOUSE_HOST", "PG_WAREHOUSE_DBNAME"])
    for name, required, defaults in [
        ("kafka-connection", "KAFKA_HOST", {"KAFKA_PORT": "9091", "KAFKA_SECURITY_PROTOCOL": "SASL_SSL"}),
        ("valkey-connection", "VALKEY_HOST", {"VALKEY_PORT": "6380", "VALKEY_TLS": "true"}),
    ]:
        yield resource("ConfigMap", name, data={
            required: os.environ[required],
            **{key: os.getenv(key, value) for key, value in defaults.items()},
        })
    yield setting("Secret", "warehouse-auth", ["PG_WAREHOUSE_USER", "PG_WAREHOUSE_PASSWORD"])
    yield setting("Secret", "valkey-auth", ["VALKEY_PASSWORD"])
    for stage in STAGES:
        yield resource("Secret", f"kafka-{stage}-auth", stringData={
            "KAFKA_CONSUMER_USERNAME": os.environ[f"KAFKA_{stage.upper()}_USERNAME"],
            "KAFKA_CONSUMER_PASSWORD": os.environ[f"KAFKA_{stage.upper()}_PASSWORD"],
        })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, help="Name of the Kubernetes context")
    parser.add_argument("--in-cluster-sources", action="store_true", help="Run private Kafka and Valkey")
    parser.add_argument("--smoke", action="store_true", help="Verify with synthetic orders after rollout")
    args = parser.parse_args()
    base = ["kubectl", "--context", args.context]
    if args.in_cluster_sources:
        os.environ.update({
            "KAFKA_HOST": "kafka.sprint9.svc.cluster.local",
            "KAFKA_PORT": "29092",
            "KAFKA_SECURITY_PROTOCOL": "PLAINTEXT",
            "VALKEY_HOST": "valkey.sprint9.svc.cluster.local",
            "VALKEY_PORT": "6379",
            "VALKEY_TLS": "false",
        })
        for stage in STAGES:
            os.environ.setdefault(f"KAFKA_{stage.upper()}_USERNAME", "")
            os.environ.setdefault(f"KAFKA_{stage.upper()}_PASSWORD", "")

    def kubectl(*arguments, body=None, check=True):
        return subprocess.run([*base, *arguments], input=body, text=True, check=check)

    kubectl("apply", "-f", "-", body=bundle([resource("Namespace", NAMESPACE)]))
    kubectl("apply", "--server-side", "-f", "-", body=bundle(list(configuration())))
    if args.in_cluster_sources:
        from sources import create_topics, sources

        kubectl("apply", "-f", "-", body=bundle(list(sources(os.environ["REGISTRY_PATH"]))))
        for source in ("kafka", "valkey"):
            kubectl("-n", NAMESPACE, "rollout", "status", f"statefulset/{source}", "--timeout=240s")
        create_topics(kubectl)
    migration = f"schema-{uuid4().hex[:8]}"
    kubectl("create", "-f", "-", body=bundle([job(migration, "pipeline.migrate", stage="cdm", migration=True)]))
    completed = kubectl("-n", NAMESPACE, "wait", "--for=condition=complete", f"job/{migration}",
                        "--timeout=240s", check=False)
    kubectl("-n", NAMESPACE, "logs", f"job/{migration}", check=False)
    completed.check_returncode()

    kubectl("apply", "-f", "-", body=bundle([deployment(stage) for stage in STAGES]))
    for stage in STAGES:
        kubectl("-n", NAMESPACE, "rollout", "status", f"deployment/{stage}", "--timeout=180s")

    if args.smoke:
        smoke = f"smoke-{uuid4().hex[:8]}"
        kubectl("create", "-f", "-", body=bundle([job(smoke, "pipeline.smoke")]))
        completed = kubectl("-n", NAMESPACE, "wait", "--for=condition=complete", f"job/{smoke}",
                            "--timeout=200s", check=False)
        kubectl("-n", NAMESPACE, "logs", f"job/{smoke}", check=False)
        completed.check_returncode()


if __name__ == "__main__":
    main()
