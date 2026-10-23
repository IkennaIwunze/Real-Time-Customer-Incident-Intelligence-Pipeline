# Real-Time Customer Incident Intelligence Pipeline

## Development Workflow & Code Conventions
- **File Edits & Writes:** All edits and writes to files require explicit user approval before execution. Never assume consent from prior conversations.

- **No Hardcoded Credentials:** Never hardcode credentials, API keys, passwords, or sensitive values in code. Always use environment variables via `os.environ.get()`. Do not add fallback defaults unless absolutely necessary—assume environment variables are always properly set. Do not repeat the same `os.environ.get()` call multiple times—extract it once and reuse the variable.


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
Single-table raw layer: `tickets` stores all incident data in one denormalized table, including customer and agent attributes directly on each record.
- `tickets`: Incremental `TKT-XXXXXXXX`, with embedded customer fields (`customer_id`, `customer_name`, `customer_email`, `customer_country`) and agent fields (`agent_id`, `agent_name`) alongside incident metadata.
- Records are generated with realistic templates, 60% resolved / 40% open mix, and include priority, channel, category, submission, resolution, and status data.
- No FKs/Indexes are enforced in the raw layer; integrity and relational normalization are applied downstream in Silver.

## Local Dev & Simulation
The simulation lambda inserts data to the Aiven instance. Tested locally with AWS Lambda RIE via Docker.
Env variables required: `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PASSWORD`, `MYSQL_DATABASE`, `MYSQL_SSL_CA`, `BATCH_SIZE`.

## Architectural Decisions & Environment Strategy
- **CDC & Kafka:** Direct connection to **Aiven Kafka** for both local testing and production. Debezium will connect to Aiven using JKS certificates mapped via Docker volumes. (No local Kafka cluster will be spun up).
- **Ingestion Trigger:** The Ingestion Lambda will use standard **AWS Kafka Event Source Mapping** to automatically pull events from Aiven Kafka topics.
- **Serving & UI:** Redis and Streamlit will run as local Docker containers via `docker-compose.yml` for testing. In production, Debezium, Redis, and Streamlit will be deployed to **ECS Fargate**.