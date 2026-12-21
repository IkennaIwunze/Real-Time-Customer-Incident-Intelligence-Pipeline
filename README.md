# Real-Time Customer Incident Intelligence Pipeline

A data pipeline that turns customer support tickets into a live dashboard. A ticket is created in a database, and shortly afterwards it shows up in charts that a support manager can read.

It runs on AWS and Aiven, and it is built from small, separate pieces that each do one job. Everything is tested with automated unit tests, and a GitHub Actions workflow builds and deploys it.

## What this project does and why

Support teams get a steady flow of tickets: billing problems, technical faults, account questions. A manager needs quick answers to simple questions. How many tickets are open? Which urgent ones have waited longest? Which channel brings in the most work? Which category takes longest to resolve?

Answering those by querying the ticket database directly is slow and puts load on the system agents use all day. This project copies every ticket change out of the database as it happens, cleans the data in stages, calculates the answers ahead of time, and stores them in a fast cache. The dashboard reads from that cache, so it loads instantly and never touches the live database.

There are no real customers in the project. A small program (the simulation) creates realistic ticket data so the whole pipeline can run end to end.

## How the data moves

```mermaid
flowchart LR
    A[Simulation Lambda] --> B[(MySQL on Aiven)]
    B --> C[Debezium]
    C --> D[(Kafka on Aiven)]
    D --> E[Ingestion Lambda]
    E --> F[(S3 bronze, Parquet)]
    F --> G[Aggregation Lambda]
    G --> H[(Iceberg silver table)]
    G --> I[(S3 gold JSON)]
    I --> J[Serving Lambda]
    J --> K[(Redis)]
    K --> L[Streamlit dashboard]
```

| Step | What happens | Where it runs |
|---|---|---|
| 1. Simulation | Creates a batch of fake tickets (100 by default) and saves them in one MySQL table. About 20% are unassigned and about 60% are already resolved, so the data looks like a real queue. | AWS Lambda |
| 2. Change capture | Debezium watches the MySQL change log and publishes every new or changed ticket to Kafka. This technique is called change data capture (CDC). The messages use the Avro format, and the Karapace schema registry stores their layout. | Debezium container on ECS Fargate |
| 3. Ingestion | Reads batches of Kafka messages, decodes them, and writes them as Parquet files to S3 under `bronze/tickets/YYYY/MM/DD/`. This raw layer is called bronze. | AWS Lambda |
| 4. Aggregation | Starts when new bronze files arrive. It merges new rows into a clean table called silver (an Iceberg table), keeping only the latest version of each ticket. Then it runs seven Athena queries in parallel and writes one summary file, `gold/dashboard_data.json`. This summary layer is called gold. | AWS Lambda and Athena |
| 5. Serving | Starts when the gold file changes. It copies the summary into Redis in a single all-or-nothing write, so the dashboard never sees half-updated data. | AWS Lambda inside a VPC |
| 6. Dashboard | Reads Redis and draws the KPIs, tables and charts. | Streamlit container on ECS Fargate |

The three layers (bronze, silver, gold) follow a common pattern. Bronze keeps the data exactly as it arrived. Silver is deduplicated and typed. Gold holds the finished numbers.

## Technology used

| Area | Technology |
|---|---|
| Language | Python 3.11 |
| Source database | MySQL (Aiven) |
| Change data capture | Debezium |
| Message streaming | Apache Kafka (Aiven), Avro, Karapace schema registry |
| Compute | AWS Lambda (container images) |
| Storage and query | Amazon S3, Parquet, Amazon Athena, Apache Iceberg |
| Cache | Redis 7 with EFS storage |
| Dashboard | Streamlit, pandas |
| Containers | Docker, Amazon ECR, Amazon ECS on Fargate |
| Networking | VPC, security groups, AWS Cloud Map, S3 gateway endpoint |
| Secrets | AWS Secrets Manager |
| Testing | pytest |
| CI/CD | GitHub Actions |

## Using the dashboard

The dashboard is a web page served on port 8501 of the ECS task, for example `http://<task-public-ip>:8501`. The address changes each time the task restarts (see Known limits below). To find the current one, open the ECS console, choose the cluster, open the running task, and copy its public IP.

**Top row.** Four tiles show the headline numbers:

- Total tickets
- Open tickets (anything not Resolved or Closed)
- Average resolution time in hours, for resolved and closed tickets only. It reads "n/a" when nothing has been resolved yet.
- Critical unresolved tickets

**Overview tab.** The 20 most recent tickets, and a bar chart of tickets by status.

**Priority queue tab.** Unresolved tickets rated High or Critical, oldest first (up to 50). Work from the top of this list.

**Analytics tab.** Ticket counts by category (with average resolution time per category), by channel, and by customer country (top 20).

**Data as of.** A line under the title shows when the summary file was last built.

**Refresh data.** The button in the sidebar reloads the numbers from Redis. The page does not update by itself.

If the dashboard shows a warning that Redis has no data, the cache is empty. This happens after a redeploy. Run the aggregation Lambda once, which rewrites the gold file and triggers the serving Lambda to refill Redis.

## Run it yourself

You need these accounts and tools:

- An AWS account (the project uses the `eu-west-1` region)
- An Aiven account with a MySQL service and a Kafka service that has Karapace enabled
- Docker Desktop
- Python 3.11
- Git and a GitHub account

The AWS steps below use the console. Names in angle brackets are yours to choose.

### 1. Get the code

```
git clone https://github.com/IkennaIwunze/Real-Time-Customer-Incident-Intelligence-Pipeline
cd Real-Time-Customer-Incident-Intelligence-Pipeline
```

### 2. Prepare the Aiven services and certificates

1. In Aiven, create the MySQL service and the Kafka service. Turn on the Karapace schema registry for Kafka.
2. Download the Kafka certificates into a `kafka_certs/` folder in the project root, and the MySQL truststore into `mysql_certs/`. Add both folders to `.gitignore` and never commit them.
3. Copy the connection details into a `.env` file in the project root. The Docker setup reads these names:

```
KAFKA_BOOTSTRAP_SERVERS=
KAFKA_TRUSTSTORE_PASSWORD=
KAFKA_KEYSTORE_PASSWORD=
KAFKA_KEY_PASSWORD=
SCHEMA_REGISTRY_URL=
MYSQL_HOST=
MYSQL_PORT=
MYSQL_USER=
MYSQL_PASSWORD=
MYSQL_SSL_TRUSTSTORE_PASSWORD=
```

### 3. Try the CDC, Redis and dashboard stack on your laptop

From the `docker` folder:

```
docker-compose --env-file ../.env up -d --build
```

This starts Debezium (port 8083), Redis (6379) and the dashboard (8501). Register the connector so Debezium starts watching MySQL:

```
curl -X POST -H "Content-Type: application/json" --data @../debezium/connectors/mysql-source-connector.json http://localhost:8083/connectors
```

Check it with `http://localhost:8083/connectors/<connector-name>/status`. The state should read RUNNING.

### 4. Set up the AWS side

Do these in the AWS console, in this order:

1. **S3.** Create buckets for the bronze and gold layers and one for Athena query results.
2. **Athena.** Create a database. Create `bronze_tickets` as an external table over the bronze Parquet path, and `silver_tickets` as an Iceberg table.
3. **ECR.** Create one repository per image: the four Lambdas, Streamlit and Debezium. Build each image from the project root with the matching file in `docker/` and push it. Use `--provenance=false` so Lambda accepts the image.
4. **Lambda.** Create four functions from the container images and set their environment variables (table below). Give each role the S3, Athena or Secrets Manager access it needs.
5. **Triggers.** Add a Kafka event source mapping to the ingestion function. Add an S3 event notification on `bronze/tickets/` for the aggregation function, and another on `gold/dashboard_data.json` for the serving function. Schedule the simulation function with EventBridge if you want steady data.
6. **Network.** Create `incident-task-sg` for the ECS task (ports 8501 and 8083 from your own IP, port 2049 from itself, port 6379 from the serving Lambda's group) and `serving-lambda-sg` for the serving Lambda. Add a free S3 gateway endpoint so the Lambda in the VPC can reach S3.
7. **EFS.** Create a file system and an access point for Redis, with mount targets in the task's subnets.
8. **Cloud Map.** Create a private namespace `incident.local` and a service `stack`. This gives the serving Lambda a stable name (`stack.incident.local`) for Redis.
9. **ECS.** Create a task definition with three containers: Redis (using the EFS volume with `--appendonly yes --dir /data`), Debezium and Streamlit. Start Streamlit only after Redis reports healthy. Create a service with the Cloud Map entry attached. Service discovery can only be set when the service is created.
10. **Secrets Manager.** Store the Kafka and MySQL values the Debezium container needs and reference them from the task definition.

Environment variables for each component:

| Component | Variables |
|---|---|
| Simulation | `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PASSWORD`, `MYSQL_DATABASE`, `MYSQL_SSL_CA`, `BATCH_SIZE` (optional, default 100) |
| Ingestion | `BRONZE_BUCKET`, `BRONZE_PREFIX` (default `bronze/tickets`), `SCHEMA_REGISTRY_URL` |
| Aggregation | `ATHENA_DATABASE`, `ATHENA_WORKGROUP`, `ATHENA_RESULTS_BUCKET`, `GOLD_BUCKET`, `GOLD_PREFIX` (default `gold`), `TIMEOUT_SECONDS` (default 300) |
| Serving | `GOLD_BUCKET`, `GOLD_PREFIX`, `REDIS_HOST`, `REDIS_PORT` (default 6379), `REDIS_PASSWORD` (optional), `REDIS_DB` (default 0), `REDIS_TTL_SECONDS` (default 86400; 0 or less means keys never expire) |
| Dashboard | `REDIS_HOST` (default localhost), `REDIS_PORT` (default 6379) |

### 5. Watch it work

1. Run the simulation Lambda from its Test tab.
2. After a short wait, check the S3 bronze folder for new Parquet files.
3. Check that `gold/dashboard_data.json` has a fresh timestamp.
4. Open the dashboard and press Refresh data.

### Cost

Fargate tasks, Aiven services and Athena queries all bill while they exist or run. When you are not using the project, set the ECS service's desired task count to 0, and stop the Aiven services.

## Running the tests

Each component has its own tests in `tests/<component>`: `simulation`, `ingestion`, `aggregation`, `serving` and `dashboard`. The tests use mocks, so they need no AWS account, database or Redis server.

Install a component's requirements, then run its tests on their own:

```
py -m pip install -r lambdas/aggregation/requirements.txt pytest
py -m pytest tests/aggregation -v
```

On macOS or Linux, use `python -m pytest`. For the dashboard, install `dashboard/requirements.txt` instead.

Run one component at a time. Several Lambdas have a file called `handler.py`, and running all the tests in one command can load the wrong one. The CI workflow runs each component separately for the same reason.

What the tests cover:

- Helper functions for each Lambda (settings, query handling, decoding, formatting)
- The Lambda handlers end to end, with S3, Athena, Kafka records and Redis replaced by stand-ins
- Failure paths, such as an S3 outage or a down schema registry, which must raise an error
- The dashboard page, run through Streamlit's built-in test runner against an in-memory stand-in for Redis

## Automated build and deploy

The workflow in `.github/workflows/ci-cd.yml` is started by hand from the Actions tab in GitHub (Run workflow). It has three stages:

1. **Test.** Runs the unit tests for all five components in parallel.
2. **Lambdas.** Builds each Lambda image, pushes it to ECR with the commit SHA as the tag, and points the function at the new image.
3. **ECS.** Builds the Streamlit and Debezium images, pushes them, writes a new task definition with the new image tags, and rolls the service over. It waits until the service is stable.

A manual run rebuilds everything. The Debezium image needs the certificate folders, so the workflow restores them from repository secrets during the build.

Repository secrets used by the workflow:

| Secret | Purpose |
|---|---|
| `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` | Access keys for a dedicated IAM user with permission to push to ECR, update Lambda functions, and update the ECS service |
| `KAFKA_CERTS_B64` | The `kafka_certs` folder, packed as a tar.gz and encoded in base64 |
| `MYSQL_TRUSTSTORE_B64` | The MySQL truststore file, encoded in base64 |

The IAM user has only the permissions the workflow needs: ECR push, Lambda code update, ECS task definition and service update, and pass-role for the ECS execution role. If you adopt this setup, consider swapping the stored keys for GitHub OIDC, which removes long-lived keys from the repository.

## Design decisions

- **Errors are raised, not returned.** Lambda treats a normal return as success. If a handler caught an S3 failure and returned a 500 response, Kafka would move on and those tickets would be lost without a trace. The ingestion, aggregation and simulation handlers raise instead, so Lambda retries and records the failure.
- **Duplicates are harmless.** Debezium can send the same ticket more than once, for example after a restart. The silver merge keeps only the newest version of each ticket, so running it twice gives the same result.
- **Silence is not allowed to hide a problem.** If the schema registry is down, the ingestion Lambda fails the batch. Skipping the record and logging a warning would have kept the logs quiet and lost data.
- **All-or-nothing cache writes.** The serving Lambda writes all Redis keys in one transaction and clears old values first, so a reader never sees a mix of old and new numbers.
- **One ECS task with three containers.** Debezium, Redis and Streamlit share a task. They talk over localhost, deploy together, and cost one task's price.
- **Precomputed answers.** The dashboard never runs a query. Athena does the heavy work once per data change, and Redis serves the result.
- **Tests that can fail.** Several tests were checked by deliberately breaking the code and confirming the test failed.

### Why the messages use Avro

Every ticket change travels from Debezium to Kafka as a message, so the message format decides how much space each change takes. I run this project on Aiven's free-tier Kafka cluster, which has a small storage limit, so I chose Avro for the messages in the cluster because it is small.

A JSON message repeats every field name in every message: `customer_country`, `priority_level`, `ticket_channel` and so on, thousands of times over. Avro writes only the values, in a compact binary form. The field names and types are sent once to the schema registry (Karapace), and each message carries a short schema ID instead. The same ticket takes less space on the cluster's disk, so more messages fit under the free-tier limit before Kafka has to discard old ones.

The registry also acts as a contract. Debezium cannot publish a message that breaks the registered schema, and the ingestion Lambda uses the schema ID to decode each message into the right columns.

Avro covers only the messages in Kafka. The data at rest in S3 is Parquet, because Athena can read a few columns from a Parquet file without scanning the rest. Avro suits moving one row at a time. Parquet suits scanning many rows for a few columns. Each format does the job it is good at.

The trade-off is that an Avro message cannot be read by eye. You need the schema to decode it, so the ingestion Lambda calls the registry, and a registry outage fails the batch (Lambda then retries it, as described above).

## Known limits

- **The dashboard address changes.** Fargate gives the task a new public IP every time it starts. Put an Application Load Balancer or CloudFront in front of Streamlit to get a stable address.
- **Access is restricted to one IP.** The security group allows port 8501 only from the IP address saved in the rule. The AWS console saves "My IP" as a fixed address, so the rule stops working when your IP changes and has to be updated.
- **Redis can start empty after a deploy.** If the EFS mount path and the Redis start command do not match, data is lost on restart. Until that is confirmed, run the aggregation Lambda after each deployment. A workflow step that invokes the serving Lambda after deployment would remove this chore.
- **A bad Kafka message can block a batch.** The ingestion Lambda retries a failing batch. A dead-letter queue on the event source mapping would park bad messages instead.
- **The aggregation Lambda reads the whole bronze table on each run.** This is fine for a demo. At larger volume, several runs could collide, and you would need to limit concurrency or process only new files.
- **The workflow is manual.** It does not yet run on pull requests or pushes.
- **The data is simulated.** Customers, agents and ticket text come from lists in the simulation's config.

## Project layout

```
.
├── .github/workflows/ci-cd.yml    Test, build and deploy workflow
├── dashboard/                     Streamlit app and its requirements
├── data/                          Local storage (raw, bronze, silver)
├── debezium/connectors/           Debezium connector definition
├── docker/                        Dockerfiles for each image and the local compose file
├── lambdas/
│   ├── simulation/                Creates fake tickets in MySQL
│   ├── ingestion/                 Kafka to S3 bronze (Parquet)
│   ├── aggregation/               Bronze to silver to gold
│   ├── serving/                   Gold JSON to Redis
└── tests/                         Unit tests per component (simulation, ingestion, aggregation, serving, dashboard)
```

## Contributing

Contributions and suggestions are welcome.

1. Fork the repository and create a branch for your change.
2. Make the change, and add or update tests in the matching `tests/<component>` folder.
3. Run that component's tests (see Running the tests) and confirm they pass.
4. Open a pull request that says what changed and why.

Ground rules:

- Never commit `.env`, `kafka_certs/`, `mysql_certs/`, passwords or access keys. If you paste logs into an issue, remove connection URLs first, because some tools print them with credentials in.
- A handler that fails should raise an error. Do not return a 500 response from a Lambda that AWS invokes for you.
- Keep changes small. One pull request should do one thing.

Ideas for first contributions: a load balancer in front of the dashboard, a dead-letter queue for the Kafka trigger, a workflow step that refills Redis after a deploy, and pull request triggers for the test job.

## Author

Built by IK ([IkennaIwunze](https://github.com/IkennaIwunze)), a self-taught data engineer based in Nigeria.