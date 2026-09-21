# Real-Time Customer Incident Intelligence Pipeline

## Architecture
- **Source**: Python Simulation Lambda -> Aiven MySQL
- **CDC / Streaming**: Debezium -> Aiven Kafka -> Avro (Karapace)
- **Lakehouse**: Ingestion Lambda -> S3 Bronze (Iceberg) -> Aggregation Lambda -> Athena Silver
- **Serving / UI**: Serving Lambda -> Redis (ECS) -> Streamlit Dashboard (ECS)
- **Orchestration / Observability**: Step Functions, CloudWatch, GH Actions

## Folder Structure
- `lambdas/`: Serverless functions (`simulation`, `ingestion`, `aggregation`, `serving`, `shared`, `local_testing`)
- `docker/`: Root folder for Dockerfiles (e.g. `Dockerfile.simulation`) and compose files
- `data/`: Local storage (`raw`, `bronze`, `silver`)
- `dashboard/`: Streamlit app
- `debezium/connectors/`: CDC JSON properties

## MySQL Schema (Raw)
No FKs/Indexes in raw layer (integrity applied at Silver).
- `customers`: 30 records, keys `CUST-XXXX`
- `agents`: 10 records, keys `AGT-XXXX`
- `tickets`: Incremental `TKT-XXXXXXXX`, 60% resolved / 40% open, realistic templates.

## Local Dev & Simulation
The simulation lambda inserts data to the Aiven instance. Tested locally with AWS Lambda RIE via Docker.
Env variables required: `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PASSWORD`, `MYSQL_DATABASE`, `MYSQL_SSL_CA`, `BATCH_SIZE`.