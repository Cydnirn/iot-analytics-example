"""
AWS Lambda – IoT Data Ingest & Anomaly Detection

Triggered by an AWS IoT Core Rule. Stores every incoming sensor reading in
DynamoDB and, if the temperature or humidity exceeds configured thresholds,
logs an anomaly entry to CloudWatch Logs under the /iot/anomaly log group.

Environment variables:
    TABLE_NAME          – DynamoDB table name (default: IoTData)
    TEMP_THRESHOLD      – temperature upper bound in Celsius (default: 35.0)
    HUMIDITY_THRESHOLD  – humidity upper bound in percent  (default: 80.0)
"""

import json
import logging
import os
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TABLE_NAME = os.environ.get("TABLE_NAME", "IoTData")
TEMP_THRESHOLD = float(os.environ.get("TEMP_THRESHOLD", "35.0"))
HUMIDITY_THRESHOLD = float(os.environ.get("HUMIDITY_THRESHOLD", "80.0"))
ANOMALY_LOG_GROUP = "/iot/anomaly"

# ---------------------------------------------------------------------------
# AWS Clients (re-used across warm invocations)
# ---------------------------------------------------------------------------
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)
logs_client = boto3.client("logs")

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _ensure_log_stream(log_stream_name: str) -> None:
    """Create the CloudWatch log group and stream if they don't exist."""
    try:
        logs_client.create_log_group(logGroupName=ANOMALY_LOG_GROUP)
    except ClientError as err:
        if err.response["Error"]["Code"] != "ResourceAlreadyExistsException":
            raise

    try:
        logs_client.create_log_stream(
            logGroupName=ANOMALY_LOG_GROUP,
            logStreamName=log_stream_name,
        )
    except ClientError as err:
        if err.response["Error"]["Code"] != "ResourceAlreadyExistsException":
            raise


def _log_anomaly(payload: dict) -> None:
    """Write an anomaly record to CloudWatch Logs."""
    device_id = payload.get("device_id", "unknown")
    month = datetime.now(timezone.utc).strftime("%Y-%m")
    stream_name = f"anomaly-{month}"

    _ensure_log_stream(stream_name)

    log_event = {
        "device_id": device_id,
        "timestamp": payload.get("timestamp", ""),
        "temperature": payload.get("temperature"),
        "humidity": payload.get("humidity"),
        "reason": [],
    }

    temp = payload.get("temperature")
    hum = payload.get("humidity")

    if temp is not None and temp > TEMP_THRESHOLD:
        log_event["reason"].append(
            f"temperature {temp}°C exceeds threshold {TEMP_THRESHOLD}°C"
        )
    if hum is not None and hum > HUMIDITY_THRESHOLD:
        log_event["reason"].append(
            f"humidity {hum}% exceeds threshold {HUMIDITY_THRESHOLD}%"
        )

    logs_client.put_log_events(
        logGroupName=ANOMALY_LOG_GROUP,
        logStreamName=stream_name,
        logEvents=[
            {
                "timestamp": int(datetime.now(timezone.utc).timestamp() * 1000),
                "message": json.dumps(log_event),
            }
        ],
    )

    logger.info("Anomaly logged for device %s: %s", device_id, log_event["reason"])


# ---------------------------------------------------------------------------
# Lambda Handler
# ---------------------------------------------------------------------------
def lambda_handler(event, context):
    """
    IoT Core Rule invocation.

    The event payload may be a raw JSON object or wrapped by IoT Core
    inside a ``payload`` key (string-encoded JSON). This handler
    normalises both shapes.
    """
    # --- Normalise payload -------------------------------------------------
    if "payload" in event:
        payload = event["payload"]
        if isinstance(payload, str):
            payload = json.loads(payload)
    else:
        payload = event

    # --- Store in DynamoDB -------------------------------------------------
    item = {
        "device_id": payload["device_id"],
        "timestamp": payload["timestamp"],
        "temperature": str(payload["temperature"])
        if payload.get("temperature") is not None
        else None,
        "humidity": str(payload["humidity"])
        if payload.get("humidity") is not None
        else None,
    }
    table.put_item(Item=item)
    logger.info("Stored item: %s / %s", item["device_id"], item["timestamp"])

    # --- Anomaly check -----------------------------------------------------
    try:
        temperature = float(payload.get("temperature", 0))
        humidity = float(payload.get("humidity", 0))
    except (TypeError, ValueError):
        logger.warning(
            "Non-numeric sensor values for device %s — skipping anomaly check",
            payload.get("device_id"),
        )
        return {"statusCode": 200}

    if temperature > TEMP_THRESHOLD or humidity > HUMIDITY_THRESHOLD:
        _log_anomaly({**payload, "temperature": temperature, "humidity": humidity})

    return {"statusCode": 200}
