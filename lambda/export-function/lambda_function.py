"""
AWS Lambda – CSV Export from DynamoDB to S3

Scans the entire IoTData DynamoDB table (with automatic pagination),
converts the result set to CSV, and uploads the file to an S3 bucket.

Intended to be invoked by AWS Step Functions on a schedule.

Environment variables:
    TABLE_NAME    – DynamoDB table name (default: IoTData)
    BUCKET_NAME   – destination S3 bucket name
    BUCKET_PREFIX – key prefix inside the bucket (default: csv/)
"""

import csv
import io
import logging
import os
from datetime import datetime, timezone

import boto3

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TABLE_NAME = os.environ.get("TABLE_NAME", "IoTData")
BUCKET_NAME = os.environ["BUCKET_NAME"]
BUCKET_PREFIX = os.environ.get("BUCKET_PREFIX", "csv/")

CSV_FIELDS = ["device_id", "timestamp", "temperature", "humidity"]

# ---------------------------------------------------------------------------
# AWS Clients
# ---------------------------------------------------------------------------
dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)
s3 = boto3.client("s3")

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _scan_all() -> list[dict]:
    """Return every item in the DynamoDB table using paginated scan."""
    items: list[dict] = []
    kwargs = {}

    while True:
        response = table.scan(**kwargs)
        items.extend(response.get("Items", []))

        last_key = response.get("LastEvaluatedKey")
        if not last_key:
            break
        kwargs["ExclusiveStartKey"] = last_key

    logger.info("Scanned %d items from table %s", len(items), TABLE_NAME)
    return items


def _to_csv(items: list[dict]) -> str:
    """Convert a list of DynamoDB items to CSV text."""
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=CSV_FIELDS, extrasaction="ignore")
    writer.writeheader()

    # DynamoDB stores everything as string; normalise known numeric fields
    for item in items:
        row = dict(item)
        for field in ("temperature", "humidity"):
            if field in row and row[field] is not None:
                try:
                    row[field] = float(row[field])
                except (ValueError, TypeError):
                    pass
        writer.writerow(row)

    return output.getvalue()


# ---------------------------------------------------------------------------
# Lambda Handler
# ---------------------------------------------------------------------------
def lambda_handler(event, context):
    """Scan DynamoDB, produce CSV, upload to S3."""
    items = _scan_all()

    if not items:
        logger.warning("No items found in table %s — skipping upload", TABLE_NAME)
        return {"statusCode": 200, "s3_key": None, "item_count": 0}

    csv_body = _to_csv(items)

    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%SZ")
    key = f"{BUCKET_PREFIX}export-{timestamp}.csv"

    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=csv_body.encode("utf-8"),
        ContentType="text/csv",
    )

    logger.info("Uploaded %d items to s3://%s/%s", len(items), BUCKET_NAME, key)

    return {
        "statusCode": 200,
        "s3_key": key,
        "item_count": len(items),
    }
