import json
import sys
import time
from datetime import datetime, timedelta, timezone
from urllib.error import URLError
from urllib.request import Request, urlopen

import boto3
import pyarrow as pa
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError
from kafka import KafkaConsumer, TopicPartition
from kafka.errors import NoBrokersAvailable
from pyiceberg.catalog import load_catalog

TOPIC = "operations.public.accounts"
TABLE = "finance.account_history"
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SCHEMA = pa.schema([
    ("id", pa.int32()),
    ("owner_name", pa.string()),
    ("status", pa.string()),
    ("valid_from", pa.timestamp("us", tz="UTC")),
    ("valid_to", pa.timestamp("us", tz="UTC")),
    ("is_current", pa.bool_()),
])


def wait_for(operation, errors):
    deadline = time.monotonic() + 180
    while True:
        try:
            return operation()
        except errors:
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)


def register_connector():
    config = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": "lab",
        "database.password": "lab",
        "database.dbname": "operations",
        "topic.prefix": "operations",
        "plugin.name": "pgoutput",
        "slot.name": "accounts_cdc",
        "publication.name": "accounts_pub",
        "publication.autocreate.mode": "disabled",
        "table.include.list": "public.accounts",
        "snapshot.mode": "initial",
        "provide.transaction.metadata": "true",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter.schemas.enable": "false",
    }
    request = Request(
        "http://connect:8083/connectors/accounts/config",
        data=json.dumps(config).encode(),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    with urlopen(request, timeout=10) as response:
        print(f"Регистрация коннектора: HTTP {response.status}")


def catalog():
    return load_catalog(
        "lab",
        type="sql",
        uri="sqlite:////catalog/iceberg.db",
        warehouse="s3://warehouse/iceberg",
        **{
            "s3.endpoint": "http://minio:9000",
            "s3.access-key-id": "labadmin",
            "s3.secret-access-key": "labstorage",
            "s3.region": "us-east-1",
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        },
    )


def ensure_bucket():
    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="labadmin",
        aws_secret_access_key="labstorage",
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}),
    )
    try:
        s3.create_bucket(Bucket="warehouse")
    except ClientError as error:
        if error.response["Error"]["Code"] not in {
            "BucketAlreadyOwnedByYou", "BucketAlreadyExists"
        }:
            raise


def apply_event(rows, event, account_id, seen):
    operation = event["op"]
    source = event["source"]
    if operation == "r":
        identity = f"snapshot:{account_id}"
        instant = EPOCH + timedelta(milliseconds=event["ts_ms"])
    else:
        transaction = event["transaction"]
        identity = f'{transaction["id"]}:{transaction["total_order"]}'
        source_us = source.get("ts_us") or source["ts_ms"] * 1000
        instant = EPOCH + timedelta(microseconds=source_us)

    if identity in seen:
        return False
    seen.add(identity)

    versions = [row for row in rows if row["id"] == account_id]
    current = next((row for row in versions if row["is_current"]), None)
    after = event["after"]
    if operation != "d" and current and all(
        current[field] == after[field] for field in ("owner_name", "status")
    ):
        return False

    # The source clock must produce nondecreasing times for each account.
    if versions and instant < max(row["valid_to"] or row["valid_from"] for row in versions):
        raise ValueError(f"Source timestamp moved backwards for account {account_id}")

    if current:
        current["valid_to"] = instant
        current["is_current"] = False
    if operation != "d":
        rows.append({
            "id": account_id,
            "owner_name": after["owner_name"],
            "status": after["status"],
            "valid_from": instant,
            "valid_to": None,
            "is_current": True,
        })
    return current is not None or operation != "d"


def consume():
    wait_for(ensure_bucket, (EndpointConnectionError,))
    store = catalog()
    store.create_namespace_if_not_exists("finance")
    table = store.create_table_if_not_exists(TABLE, schema=SCHEMA)

    wait_for(register_connector, (URLError, TimeoutError))
    consumer = wait_for(
        lambda: KafkaConsumer(
            bootstrap_servers="kafka:9092",
            enable_auto_commit=False,
            auto_offset_reset="none",
        ),
        (NoBrokersAvailable,),
    )
    deadline = time.monotonic() + 180
    partitions = consumer.partitions_for_topic(TOPIC)
    while not partitions:
        if time.monotonic() >= deadline:
            raise RuntimeError(f"No partition metadata for CDC topic: {TOPIC}")
        consumer.topics()
        time.sleep(2)
        partitions = consumer.partitions_for_topic(TOPIC)

    if partitions != {0}:
        raise RuntimeError("Demo requires exactly one CDC partition")
    partition = TopicPartition(TOPIC, 0)
    consumer.assign([partition])
    consumer.seek(partition, int(table.properties.get("cdc.next-offset", "0")))
    seen = set(json.loads(table.properties.get("cdc.seen-events", "[]")))

    while True:
        records = consumer.poll(timeout_ms=2000, max_records=500).get(partition, [])
        if not records:
            continue
        rows = table.scan().to_arrow().to_pylist()
        changed = False
        for record in records:
            if record.value is None:
                continue
            event = json.loads(record.value)
            if event["op"] not in {"r", "c", "u", "d"}:
                raise ValueError(f'Unsupported CDC operation: {event["op"]}')
            account_id = json.loads(record.key)["id"]
            changed |= apply_event(rows, event, account_id, seen)
        next_offset = records[-1].offset + 1
        with table.transaction() as transaction:
            if changed:
                transaction.overwrite(pa.Table.from_pylist(rows, schema=SCHEMA))
            transaction.set_properties(**{
                "cdc.next-offset": str(next_offset),
                "cdc.seen-events": json.dumps(sorted(seen)),
            })
        print(f"CDC: {len(records)} сообщений, следующий offset {next_offset}")


def show(as_of=None):
    table = catalog().load_table(TABLE)
    rows = table.scan().to_arrow().to_pylist()
    if as_of:
        instant = datetime.fromisoformat(as_of)
        if instant.utcoffset() is None:
            raise ValueError("Specify a timezone, for example +00:00")
        rows = [
            row for row in rows
            if row["valid_from"] <= instant
            and (row["valid_to"] is None or instant < row["valid_to"])
        ]
    for row in sorted(rows, key=lambda row: (row["id"], row["valid_from"])):
        print(json.dumps(row, default=str, ensure_ascii=False))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "show":
        show(*sys.argv[2:])
    else:
        consume()
