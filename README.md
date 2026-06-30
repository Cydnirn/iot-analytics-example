# IoT & Data Analytics Pipeline – Workshop Module

A simple **end‑to‑end IoT data pipeline** built on AWS serverless services. A Python‑based dummy sensor publishes temperature and humidity readings to **AWS IoT Core**; the data is stored in **DynamoDB**, anomalies are logged to **CloudWatch**, and a **Step Functions** workflow periodically exports everything to **S3** as CSV. Finally, an **AWS Glue ETL job** cleans the data and makes it queryable via **Amazon Athena**.

> **Goal**: Learn the essentials of ingesting, storing, processing, and querying IoT data on AWS — without managing any servers.

## Architecture

```text
+-------------------+      +-------------------+      +-------------------+
|  Dummy IoT Device | ---> |   AWS IoT Core    | ---> |  IoT Core Rule    |
|  (Python script)  |      | (MQTT / HTTPS)    |      | (SQL SELECT ...)  |
+-------------------+      +-------------------+      +-------------------+
                                                                |
                                                                v
                                                    +-----------------------+
                                                    |  Lambda: Ingest &     |
                                                    |  Anomaly Detection    |
                                                    +-----------------------+
                                                      /                    \
                                                     /                      \
                                                    v                        v
                                        +------------------+    +--------------------------+
                                        |   DynamoDB       |    |  CloudWatch Logs         |
                                        |   (store data)   |    |  (/iot/anomaly)          |
                                        +------------------+    +--------------------------+
                                                      |
                                                      v
                                          +-----------------------+
                                          |  Step Function #2     |
                                          |  - Scan DynamoDB      |
                                          |  - Invoke Lambda CSV  |
                                          +-----------------------+
                                                      |
                                                      v
                                          +-----------------------+
                                          |  Lambda: CSV Export   |
                                          |  (write to S3)        |
                                          +-----------------------+
                                                      |
                                                      v
                                          +-----------------------+
                                          |  S3 Bucket            |
                                          |  (csv/ folder)        |
                                          +-----------------------+
                                                      |
                                                      v
                                          +-----------------------+
                                          |  AWS Glue ETL Job     |
                                          |  (clean & transform)  |
                                          +-----------------------+
                                                      |
                                                      v
                                          +-----------------------+
                                          |  Athena Query Engine  |
                                          |  (SQL on cleaned data)|
                                          +-----------------------+
```

## Repository Layout

```
├── device/
│   ├── device.py              # IoT device simulator (MQTT publisher)
│   ├── device_config.json     # Configuration template
│   └── requirements.txt       # Python dependencies
├── lambda/
│   ├── ingest-function/
│   │   └── lambda_function.py # Ingest & anomaly detection Lambda
│   └── export-function/
│       └── lambda_function.py # CSV export Lambda
├── step-functions/
│   └── export_state_machine.json  # Step Functions definition (JSON)
├── glue/
│   └── etl_script.py          # Glue ETL job (PySpark)
├── athena/
│   └── queries.sql            # Sample Athena SELECT queries
├── AGENTS.md                  # Detailed architecture & setup guide
└── README.md                  # This file
```

---

## Deployment To‑Do List

Work through each section in order. Items marked `[ ]` are manual steps you perform once.

### 1. DynamoDB Table

- [ ] Create table **`IoTData`**
  - Partition key: `device_id` (String)
  - Sort key: `timestamp` (String, ISO‑8601 e.g. `2025-03-20T10:00:00Z`)
  - Capacity mode: **On‑demand** (recommended for this workshop)

### 2. Lambda – Ingest & Anomaly Detection

- [ ] Create Lambda function (`IngestFunction`)

  | Setting            | Value                                          |
  |--------------------|------------------------------------------------|
  | Runtime            | Python 3.12                                    |
  | Handler            | `lambda_function.lambda_handler`               |
  | Timeout            | 15 s                                           |
  | Memory             | 128 MB                                         |
  | IAM Role           | See permissions below                           |
  | Environment vars   | `TABLE_NAME=IoTData`, `TEMP_THRESHOLD=35.0`, `HUMIDITY_THRESHOLD=80.0` |

- [ ] Attach IAM policy granting:
  - `dynamodb:PutItem` on `IoTData`
  - `logs:CreateLogGroup`, `logs:CreateLogStream`, `logs:PutLogEvents` on `*`

### 3. AWS IoT Core

- [ ] Create a **Thing** named `DummyDevice`
- [ ] Download device certificate, private key, and Amazon Root CA 1 — place them in `device/certs/`
- [ ] Attach an IoT Policy to the certificate allowing:
  - `iot:Connect`, `iot:Publish`, `iot:Receive` on topic `iot/data`
- [ ] Create an **IoT Core Rule**:
  - SQL: `SELECT * FROM 'iot/data'`
  - Action: Invoke Lambda `IngestFunction`
- [ ] Ensure Lambda has a **resource‑based policy** permitting `iot.amazonaws.com` to invoke it

### 4. Lambda – CSV Export & Step Functions

- [ ] Create Lambda function (`ExportFunction`)

  | Setting            | Value                                          |
  |--------------------|------------------------------------------------|
  | Runtime            | Python 3.12                                    |
  | Handler            | `lambda_function.lambda_handler`               |
  | Timeout            | 5 min                                          |
  | Memory             | 512 MB                                         |
  | IAM Role           | See permissions below                           |
  | Environment vars   | `TABLE_NAME=IoTData`, `BUCKET_NAME=<your-bucket>`, `BUCKET_PREFIX=csv/` |

- [ ] Attach IAM policy granting:
  - `dynamodb:Scan` on `IoTData`
  - `s3:PutObject` on `<your-bucket>/csv/*`
  - `logs:*`

- [ ] Create **Step Functions state machine** — upload `step-functions/export_state_machine.json`
- [ ] (Optional) Add an **EventBridge schedule** to trigger the state machine periodically (e.g. every hour)

### 5. S3 Bucket

- [ ] Create S3 bucket (e.g. `iot-data-export-<account-id>`)
  - Block all public access
  - Enable server‑side encryption (SSE‑S3 or KMS)

### 6. AWS Glue ETL Job

- [ ] Create a **Glue ETL job** of type Spark

  | Setting       | Value                                    |
  |---------------|------------------------------------------|
  | IAM Role      | See below                                |
  | Script path   | Upload `glue/etl_script.py`              |
  | Job params    | `--INPUT_PATH=s3://<bucket>/csv/`, `--DATA_BUCKET=<bucket>`, `--DATABASE_NAME=iot_db`, `--TABLE_NAME=cleaned_iot` |

  The job will:
  1. Read raw CSV from `s3://<bucket>/csv/`
  2. Clean & transform (drop nulls, cast types, filter outliers, deduplicate)
  3. Write the cleaned DataFrame **directly into the Glue Data Catalog** as `iot_db.cleaned_iot` (the underlying Parquet is stored at `s3://<bucket>/glue/iot_db/cleaned_iot/`, managed entirely by Glue)

- [ ] IAM Role needs access to:
  - Read from `s3://<bucket>/csv/`
  - Write to `s3://<bucket>/glue/`
  - Glue catalog permissions (`glue:CreateDatabase`, `glue:CreateTable`, `glue:UpdateTable`) on database `iot_db`
  - `AWSGlueServiceRole` managed policy is a good starting point

- [ ] Run the job after the first CSV export exists

### 7. Amazon Athena

> **No manual `CREATE TABLE` step** — the Glue ETL job already registered the `iot_db.cleaned_iot` table in the Glue Data Catalog. Athena discovers it automatically.

- [ ] Set up an S3 bucket for Athena query results (e.g. `s3://<bucket>/athena-results/`)
- [ ] Open the Athena console, select the `iot_db` database, and run the queries from `athena/queries.sql`

### 8. Run the Device Simulator

- [ ] Update `device/device_config.json` with your IoT endpoint and certificate paths
- [ ] Install dependencies:
  ```bash
  cd device
  pip install -r requirements.txt
  ```
- [ ] Run the simulator:
  ```bash
  python device.py
  ```

### 9. Validate the Pipeline

- [ ] Confirm items appear in the **DynamoDB** `IoTData` table
- [ ] Check **CloudWatch Logs** `/iot/anomaly` for anomaly entries
- [ ] Trigger the **Step Functions** execution — verify CSV lands in S3
- [ ] Run the **Glue ETL job** — verify Parquet files appear in `cleaned/`
- [ ] Run **Athena** queries from `athena/queries.sql` (the `iot_db.cleaned_iot` table is already in the catalog)

---

## Cleanup

To avoid ongoing costs, delete these resources when done:

- [ ] DynamoDB table `IoTData`
- [ ] Lambda functions `IngestFunction` and `ExportFunction`
- [ ] IoT Core Thing, certificate, and policy
- [ ] IoT Core Rule
- [ ] Step Functions state machine
- [ ] S3 bucket (empty it first)
- [ ] Glue ETL job and `iot_db` database
- [ ] Athena query‑results S3 bucket
- [ ] CloudWatch log groups (`/aws/lambda/*`, `/iot/anomaly`)

---

## Extensions

- Replace static thresholds with **Amazon SageMaker** for ML‑based anomaly detection
- Stream data through **Kinesis Data Firehose** → S3 for near‑real‑time analytics
- Add **SNS / SES** alerts when anomalies are detected
- Build a **QuickSight dashboard** on top of the cleaned dataset
- Partition S3 data by date (`csv/dt=YYYY-MM-DD/`) for better Athena query performance

## References

- [AWS IoT Core Developer Guide](https://docs.aws.amazon.com/iot/latest/developerguide/what-is-aws-iot.html)
- [AWS Lambda Developer Guide](https://docs.aws.amazon.com/lambda/latest/dg/welcome.html)
- [Amazon DynamoDB Developer Guide](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Introduction.html)
- [AWS Step Functions Developer Guide](https://docs.aws.amazon.com/step-functions/latest/dg/welcome.html)
- [AWS Glue Developer Guide](https://docs.aws.amazon.com/glue/latest/dg/what-is-glue.html)
- [Amazon Athena User Guide](https://docs.aws.amazon.com/athena/latest/ug/what-is.html)
