<div align="center">

# Enterprise Cloud Data Warehouse for Music Streaming Analytics

[![Python](https://img.shields.io/badge/Python-3.8%2B-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![AWS Redshift](https://img.shields.io/badge/AWS-Redshift-232F3E?logo=amazon-aws&logoColor=white)](https://aws.amazon.com/redshift/)
[![Amazon S3](https://img.shields.io/badge/Amazon-S3-569A31?logo=amazon-s3&logoColor=white)](https://aws.amazon.com/s3/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Infrastructure as Code](https://img.shields.io/badge/IaC-boto3-blue)](redshift_setup.py)

**A production-oriented ETL pipeline that ingests music streaming event logs and song metadata from S3, stages them in Amazon Redshift, and transforms them into a star-schema analytics warehouse.**

[Architecture](#architecture) · [Data Model](#data-model) · [Pipeline Workflow](#pipeline-workflow) · [Running Locally](#running-locally) · [Future Improvements](#future-improvements)

</div>

---

## Executive Summary

Music streaming platforms generate high-volume, semi-structured event data — page views, session activity, and playback events — alongside structured catalog metadata for songs and artists. Product, analytics, and growth teams need a reliable way to answer questions like *Which songs drive the most engagement?*, *Who are the most active listeners?*, and *How does listening behavior vary by geography and time of day?*

Raw JSON logs in object storage are not optimized for analytical workloads. Ad-hoc queries against S3 are slow, expensive, and difficult to govern. Organizations solve this by building **ELT pipelines** that land data in a columnar cloud data warehouse, apply dimensional modeling, and expose curated tables to BI tools and data scientists.

This project implements that pattern end-to-end:

| Outcome | Business Value |
|---------|----------------|
| **Curated star-schema warehouse** | Fast, predictable SQL for product and analytics teams |
| **Automated S3 → Redshift ingestion** | Eliminates manual data movement and reduces operational toil |
| **Infrastructure provisioning via code** | Repeatable cluster and IAM setup across environments |
| **Distribution and sort key tuning** | Query performance aligned with common analytical access patterns |

I designed and built this pipeline to demonstrate how I approach cloud data warehouse engineering: schema design driven by query patterns, infrastructure automation, and performance-conscious Redshift physical design.

---

## Architecture

The pipeline follows a classic **ELT** pattern — extract and load raw data into staging tables, then transform in-database using SQL.

```mermaid
flowchart TB
    subgraph Sources["Source Systems"]
        LOGS["Event Logs<br/><small>JSON · partitioned by year/month</small>"]
        SONGS["Song Catalog<br/><small>JSON · partitioned by track ID prefix</small>"]
    end

    subgraph AWS["AWS Cloud"]
        S3[("Amazon S3<br/>Object Storage")]
        IAM["IAM Role<br/><small>S3ReadOnlyAccess</small>"]
        RS[("Amazon Redshift<br/>Analytics Warehouse")]
    end

    subgraph Layers["Redshift Layers"]
        STG["Staging Layer<br/><small>staging_events · staging_songs</small>"]
        DIM["Dimension Tables<br/><small>users · songs · artists · time</small>"]
        FACT["Fact Table<br/><small>fact_songplays</small>"]
    end

    subgraph Consumption["Downstream"]
        BI["BI / Reporting<br/><small>SQL · pandas</small>"]
    end

    LOGS --> S3
    SONGS --> S3
    S3 -->|"COPY (parallel load)"| STG
    IAM -.->|"authorizes"| S3
    IAM -.->|"attached to cluster"| RS
    STG -->|"INSERT … SELECT"| DIM
    STG -->|"JOIN + filter"| FACT
    DIM --> FACT
    FACT --> BI
    DIM --> BI

    style Sources fill:#f0f4f8,stroke:#64748b
    style AWS fill:#fff7ed,stroke:#ea580c
    style Layers fill:#eff6ff,stroke:#2563eb
    style Consumption fill:#f0fdf4,stroke:#16a34a
```

<details>
<summary><strong>Component responsibilities</strong></summary>

| Component | Role |
|-----------|------|
| **Amazon S3** | Durable landing zone for raw JSON event logs and song metadata |
| **IAM Role** | Grants Redshift secure, scoped read access to S3 without embedding credentials |
| **Staging tables** | Hold raw COPY-loaded data before transformation; isolate schema drift from analytics tables |
| **Dimension tables** | Conformed descriptors for users, songs, artists, and time |
| **Fact table** | Grain-level song play events with foreign keys to all dimensions |
| **Python orchestration** | Provisions infrastructure, creates schema, and executes the ETL workflow |

</details>

---

## Technology Stack

| Category | Technology | Purpose |
|----------|------------|---------|
| **Language** | ![Python](https://img.shields.io/badge/-Python-3776AB?logo=python&logoColor=white) Python 3.8+ | ETL orchestration, infrastructure automation, query execution |
| **Query Language** | ![SQL](https://img.shields.io/badge/-SQL-CC2927?logo=postgresql&logoColor=white) Redshift SQL | DDL, COPY, and transformation logic |
| **Data Warehouse** | ![Redshift](https://img.shields.io/badge/-Redshift-232F3E?logo=amazon-aws&logoColor=white) Amazon Redshift | Columnar MPP analytics warehouse |
| **Object Storage** | ![S3](https://img.shields.io/badge/-S3-569A31?logo=amazon-s3&logoColor=white) Amazon S3 | Raw JSON data lake |
| **Cloud SDK** | ![boto3](https://img.shields.io/badge/-boto3-232F3E?logo=amazon-aws&logoColor=white) boto3 / botocore | IAM role, Redshift cluster, EC2 security group management |
| **Database Driver** | ![psycopg2](https://img.shields.io/badge/-psycopg2-336791?logo=postgresql&logoColor=white) psycopg2 | Redshift connectivity (PostgreSQL wire protocol) |
| **Data Processing** | ![pandas](https://img.shields.io/badge/-pandas-150458?logo=pandas&logoColor=white) pandas | Cluster property inspection and query result display |
| **Configuration** | `configparser` | Environment-specific settings via `dwh.cfg` |
| **Identity & Access** | AWS IAM | Least-privilege S3 access for Redshift COPY operations |
| **Data Format** | JSON | Semi-structured source files with Redshift JSONPath parsing |

> **Note:** This project intentionally uses a lightweight Python stack. Orchestration tools like Airflow, transformation frameworks like dbt, and IaC tools like Terraform are natural extensions — see [Future Improvements](#future-improvements).

---

## Data Model

I selected a **star schema** because the primary access pattern is analytical: aggregations and filters over song play events joined to descriptive dimensions. Star schemas minimize join complexity, align with BI tool expectations, and map cleanly to Redshift's MPP query planner.

### Entity Relationship

```mermaid
erDiagram
    fact_songplays ||--o{ dim_users : "user_id"
    fact_songplays ||--o{ dim_songs : "song_id"
    fact_songplays ||--o{ dim_artists : "artist_id"
    fact_songplays ||--o{ dim_times : "start_time"

    fact_songplays {
        int songplay_id PK
        timestamp start_time SK
        int user_id FK
        varchar level
        varchar song_id FK
        varchar artist_id FK
        int session_id
        varchar location
        varchar user_agent
    }

    dim_users {
        int user_id PK
        varchar first_name
        varchar last_name
        varchar gender
        varchar level
    }

    dim_songs {
        varchar song_id PK
        varchar title SK
        varchar artist_id FK
        int year
        numeric duration
    }

    dim_artists {
        varchar artist_id PK
        varchar artist_name SK
        varchar artist_location
        float latitude
        float longitude
    }

    dim_times {
        int time_id PK
        timestamp start_time SK
        int hour
        int day
        int week
        int month
        int year
        int weekday
    }
```

### Fact Table

**`fact_songplays`** — one row per song play event (grain: individual playback).

| Column | Description |
|--------|-------------|
| `songplay_id` | Surrogate key (`IDENTITY`) |
| `start_time` | Event timestamp — **sort key** for time-range queries |
| `user_id` | Listener reference |
| `level` | Subscription tier at time of play (`free` / `paid`) |
| `song_id`, `artist_id` | Catalog references |
| `session_id` | Application session identifier |
| `location` | Listener metro area |
| `user_agent` | Client browser / device string |

Only events where `page = 'NextSong'` and `user_id IS NOT NULL` are loaded, ensuring the fact table captures confirmed playback actions.

### Dimension Tables

| Table | Purpose | Key Design Choice |
|-------|---------|-------------------|
| **`dim_users`** | Listener attributes (name, gender, subscription level) | `DISTSTYLE ALL` — small table replicated to every slice for co-located joins |
| **`dim_songs`** | Song metadata (title, year, duration) | `DISTKEY artist_id` — balanced distribution; `SORTKEY title` for title searches |
| **`dim_artists`** | Artist metadata including geolocation | `DISTSTYLE AUTO` — avoids manual skew on high-cardinality keys |
| **`dim_times`** | Timestamp decomposed into hour, day, week, month, year, weekday | `SORTKEY start_time` — accelerates time-based filtering and grouping |

### Staging Tables

| Table | Source | Purpose |
|-------|--------|---------|
| **`staging_events`** | S3 event logs | Raw JSON parsed via JSONPath manifest |
| **`staging_songs`** | S3 song metadata | Raw catalog records (`FORMAT AS JSON 'auto'`) |

Both use `DISTSTYLE EVEN` — they are transient load targets, not join-optimized analytics tables.

### Why Star Schema?

| Alternative | Tradeoff | My Decision |
|-------------|----------|-------------|
| **Snowflake schema** | Normalized dimensions reduce redundancy but increase join depth | Rejected — dimension tables are small; denormalization cost is negligible |
| **Wide denormalized table** | Simple queries but massive redundancy and update anomalies | Rejected — poor fit for evolving catalog metadata |
| **Star schema** | Fast aggregations, intuitive for analysts, Redshift-optimized | **Selected** — matches query patterns and team skill sets |

### Physical Design Summary

| Table | Diststyle | Distkey | Sortkey |
|-------|-----------|---------|---------|
| `fact_songplays` | AUTO | — | `start_time` |
| `dim_users` | ALL | — | `user_id` |
| `dim_songs` | KEY | `artist_id` | `title` |
| `dim_artists` | AUTO | — | `artist_name` |
| `dim_times` | AUTO | — | `start_time` |
| `staging_events` | EVEN | — | — |
| `staging_songs` | EVEN | — | — |

---

## Pipeline Workflow

```mermaid
sequenceDiagram
    participant Dev as Operator
    participant Setup as redshift_setup.py
    participant AWS as AWS APIs
    participant DDL as create_tables.py
    participant ETL as etl.py
    participant RS as Redshift

    Dev->>Setup: python redshift_setup.py --create
    Setup->>AWS: Create IAM role (S3ReadOnlyAccess)
    Setup->>AWS: Create Redshift cluster
    Setup->>AWS: Open security group port 5439
    Setup->>RS: Test psycopg2 connection

    Dev->>DDL: python create_tables.py
    DDL->>RS: DROP existing tables (if any)
    DDL->>RS: CREATE staging + dimension + fact tables

    Dev->>ETL: python etl.py
    ETL->>RS: COPY staging_events ← S3 log_data
    ETL->>RS: COPY staging_songs ← S3 song_data
    ETL->>RS: INSERT dim_users (deduplicated, latest record)
    ETL->>RS: INSERT dim_songs
    ETL->>RS: INSERT dim_artists (distinct)
    ETL->>RS: INSERT dim_times (timestamp decomposition)
    ETL->>RS: INSERT fact_songplays (staging join + filter)

    Dev->>RS: python example_queries.py
    RS-->>Dev: Analytics results + query timings
```

### Stage 1 — Infrastructure Provisioning

`redshift_setup.py` automates the AWS footprint:

1. **IAM role** — created (or retrieved) with `AmazonS3ReadOnlyAccess`, trusted by `redshift.amazonaws.com`
2. **Redshift cluster** — provisioned with configurable node type, node count, and attached IAM role
3. **Network access** — security group ingress opened on port `5439`
4. **Health check** — connection validated via `psycopg2`

```bash
python redshift_setup.py --create   # Provision cluster
python redshift_setup.py --test     # Verify connectivity
python redshift_setup.py --delete   # Tear down cluster
```

### Stage 2 — Schema Initialization

`create_tables.py` performs an **idempotent full reset** of the warehouse schema:

1. Drop all staging and analytics tables (if they exist)
2. Create tables in dependency order: dimensions first, then the fact table

All DDL lives in `sql_queries.py` as parameterized query strings — a single source of truth for schema and ETL logic.

### Stage 3 — Extract & Load (Staging)

`etl.py` executes parallel S3 COPY commands:

| Target | S3 Source | Format |
|--------|-----------|--------|
| `staging_events` | `s3://…/log_data` | JSON with explicit JSONPath manifest |
| `staging_songs` | `s3://…/song_data` | JSON auto-detection |

Redshift's COPY command leverages the cluster's MPP architecture to load data in parallel directly from S3.

### Stage 4 — Transform (Analytics Tables)

SQL `INSERT … SELECT` statements populate the star schema:

- **`dim_users`** — `DISTINCT` on `user_id`, ordered by `ts DESC` to retain the most recent user attributes
- **`dim_songs`** / **`dim_artists`** — loaded from song metadata staging
- **`dim_times`** — timestamps converted from epoch milliseconds and decomposed with `EXTRACT`
- **`fact_songplays`** — inner join of `staging_events` and `staging_songs` on song title + artist name, filtered to `NextSong` page events

### Stage 5 — Validation & Analytics

- **`stl_load_errors.py`** — inspects Redshift's `stl_load_errors` system table for COPY failures
- **`example_queries.py`** — runs five analytical queries with execution timing

---

## Features

| Capability | Implementation | Notes |
|------------|----------------|-------|
| **Infrastructure as Code** | `redshift_setup.py` via boto3 | Programmatic IAM role + cluster lifecycle |
| **Staging layer pattern** | `staging_events`, `staging_songs` | Isolates raw ingestion from curated analytics |
| **Star-schema modeling** | 1 fact + 4 dimensions | Optimized for aggregation-heavy workloads |
| **Parallel S3 loading** | Redshift `COPY` | MPP-native bulk ingest |
| **Idempotent schema setup** | Drop-then-create in `create_tables.py` | Safe re-runs for development |
| **Full reload ETL** | Truncate-via-drop + re-insert | Appropriate for batch MVP; incremental loading is a future enhancement |
| **Load error diagnostics** | `stl_load_errors.py` | Surfaces COPY failures from system tables |
| **Query benchmarking** | Timed queries in `example_queries.py` | Validates sort key and distribution choices |
| **Configuration management** | `dwh.cfg` (gitignored) | Separates secrets from source code |
| **Error handling** | Try/except in setup and query scripts | Graceful failure with actionable console output |

<details>
<summary><strong>What this MVP intentionally omits</strong></summary>

- Incremental / CDC loading
- Workflow scheduling (cron, Airflow)
- Automated data quality test suites
- CI/CD pipelines
- Secrets management (AWS Secrets Manager / Parameter Store)

These are documented as [Future Improvements](#future-improvements).

</details>

---

## Performance Considerations

Redshift performance depends on how data is physically laid out across nodes (slices). I made deliberate choices for each table class:

### Distribution Keys

| Strategy | Applied To | Rationale |
|----------|------------|-----------|
| **DISTSTYLE ALL** | `dim_users` | Small dimension replicated on every slice — eliminates redistribution during fact joins |
| **DISTKEY** | `dim_songs` (`artist_id`) | Co-locates songs with their artists; relatively balanced cardinality |
| **DISTSTYLE AUTO** | `fact_songplays`, `dim_artists`, `dim_times` | Delegates to Redshift's optimizer to avoid manual skew |
| **DISTSTYLE EVEN** | Staging tables | Simple round-robin for transient data not involved in complex joins |

### Sort Keys

| Table | Sort Key | Query Pattern Served |
|-------|----------|---------------------|
| `fact_songplays` | `start_time` | Time-range filters, chronological ordering |
| `dim_songs` | `title` | Song title lookups and pattern searches |
| `dim_artists` | `artist_name` | Artist name ordering and filtering |
| `dim_times` | `start_time` | Time dimension joins and temporal grouping |
| `dim_users` | `user_id` | Point lookups by user |

### Parallel Processing

- **COPY from S3** — Redshift automatically parallelizes loads across slices, one file per slice where possible
- **MPP query execution** — aggregation queries in `example_queries.py` benefit from zone-map pruning on sort keys after the first scan

### Observed Query Performance

Sample results from a 4-node `ra3.large` cluster (first-run timings; subsequent queries benefit from cache):

| Query | Time |
|-------|------|
| Top 10 locations by song plays | ~0.3s |
| Most popular artists | ~5.5s |
| Top 10 most played songs | ~6.4s |
| Song plays by weekday | ~6.7s |
| Top 10 most active users | ~7.4s |

Location aggregations on `fact_songplays` are fastest because they avoid multi-table joins. Dimensional joins pay a one-time compilation and cache-warming cost on first execution.

---

## Running Locally

### Prerequisites

- Python 3.8+
- AWS account with permissions for IAM, Redshift, EC2 (security groups), and S3 read access
- Sample datasets accessible from your Redshift cluster's IAM role (public JSON logs and song metadata in S3)

### 1. Clone and install dependencies

```bash
git clone https://github.com/<your-username>/music-streaming-data-warehouse.git
cd music-streaming-data-warehouse

pip install -r requirements.txt
```

### 2. Configure credentials

Copy the example config and fill in your values:

```bash
cp dwh.cfg.example dwh.cfg
```

```ini
[AWS]
KEY=<your-aws-access-key-id>
SECRET=<your-aws-secret-access-key>

[DWH]
HOST=                          # Populated after cluster creation
DB_NAME=dev
DB_USER=awsuser
DB_PASSWORD=<strong-password>
DB_PORT=5439
DWH_CLUSTER_TYPE=single-node  # or multi-node
DWH_NUM_NODES=1
DWH_NODE_TYPE=ra3.large
DWH_IAM_ROLE_NAME=dwhRole
DWH_CLUSTER_IDENTIFIER=dwhCluster

[IAM_ROLE]
ARN=                           # Populated after IAM role creation
```

> **Security:** `dwh.cfg` is gitignored. Never commit credentials to version control.

### 3. Provision infrastructure

```bash
python redshift_setup.py --create
```

Copy the printed **IAM Role ARN** and **Cluster endpoint** into `dwh.cfg`, then verify connectivity:

```bash
python redshift_setup.py --test
```

### 4. Create schema

```bash
python create_tables.py
```

### 5. Run the ETL pipeline

```bash
python etl.py
```

Expected output:

```
⏳ Loading staging tables...
⏳ Loading analytical tables...
✅ Done loading tables!
```

### 6. Validate and explore

```bash
# Check for COPY errors
python stl_load_errors.py

# Run analytical queries with timing
python example_queries.py
```

### 7. Tear down (avoid ongoing AWS charges)

```bash
python redshift_setup.py --delete
```

---

## Future Improvements

This repository is a functional MVP. The following enhancements would move it toward a production-grade platform:

| Area | Enhancement | Benefit |
|------|-------------|---------|
| **Orchestration** | [Apache Airflow](https://airflow.apache.org/) or AWS Step Functions | Scheduled, monitored, retryable pipeline runs |
| **Infrastructure** | [Terraform](https://www.terraform.io/) / AWS CDK | Declarative, reviewable, multi-environment IaC |
| **Transformations** | [dbt](https://www.getdbt.com/) | Version-controlled SQL models, documentation, lineage |
| **Data Quality** | [Great Expectations](https://greatexpectations.io/) | Automated schema and statistical validation |
| **Lineage** | [OpenLineage](https://openlineage.io/) | End-to-end data lineage for debugging and compliance |
| **Contracts** | Data Contracts | Explicit SLAs between producers and consumers |
| **CI/CD** | GitHub Actions | Lint, test, and validate SQL on every pull request |
| **Incremental Loading** | Merge / upsert on `songplay_id` | Reduce load times and warehouse churn |
| **Monitoring** | CloudWatch + Redshift system tables | Alerting on load failures, disk usage, query latency |
| **Observability** | Structured logging (JSON) + correlation IDs | Traceable pipeline runs across services |
| **Secrets** | AWS Secrets Manager | Eliminate plaintext credentials in config files |
| **Containerization** | Docker | Reproducible local and CI environments |

---

## Lessons Learned

### Staging before transforming

Loading raw JSON into staging tables before applying business logic was the right call. When a COPY failed due to JSONPath mismatches, I could inspect `staging_events` column metadata and `stl_load_errors` without corrupting analytics tables.

### Distribution key selection requires data profiling

I initially considered distributing `fact_songplays` on `user_id`, but high-cardinality keys with skewed access patterns can create hot slices. I chose `DISTSTYLE AUTO` for the fact table and `DISTKEY artist_id` for songs after analyzing cardinality — letting Redshift optimize where manual tuning had unclear benefit.

### Join logic is the highest-risk transformation

Linking event logs to song metadata via `(song title, artist name)` works for this dataset but is fragile in production. A production pipeline would join on stable surrogate keys (`song_id`) emitted by the application at event time.

### Full reloads are fine until they aren't

Drop-and-reload simplifies development and guarantees consistency. At scale, I would introduce incremental loads keyed on event timestamp with merge semantics and late-arriving data handling.

### Infrastructure automation saves hours

Provisioning a Redshift cluster, IAM role, and security group manually is error-prone. Codifying it in `redshift_setup.py` made teardown and re-creation repeatable — a pattern I'd extend with Terraform for team use.

---

## Repository Structure

```
.
├── README.md                 # Project documentation
├── requirements.txt          # Python dependencies
├── dwh.cfg.example           # Configuration template (copy to dwh.cfg)
├── sql_queries.py            # All DDL, COPY, and INSERT statements
├── redshift_setup.py         # AWS infrastructure provisioning (IAM, cluster, networking)
├── create_tables.py          # Drop and create warehouse schema
├── etl.py                    # Staging COPY + analytics INSERT orchestration
├── example_queries.py        # Sample analytical queries with timing
├── stl_load_errors.py        # COPY error diagnostics utility
└── images/
    └── schema_design.svg     # Star schema visual diagram
```

---

## Screenshots

### Star Schema Design

![Star schema diagram showing fact_songplays connected to dim_users, dim_songs, dim_artists, and dim_times](images/schema_design.svg)

### Sample Analytics Output

<details>
<summary><strong>Top 10 Most Played Songs</strong></summary>

| Title | Play Count |
|-------|------------|
| You're The One | 37 |
| I CAN'T GET STARTED | 9 |
| Catch You Baby (Steve Pitron & Max Sanna Radio Edit) | 9 |
| Nothin' On You [feat. Bruno Mars] (Album Version) | 8 |
| Hey Daddy (Daddy's Home) | 6 |

</details>

<details>
<summary><strong>Top 10 Most Active Users</strong></summary>

| User ID | First Name | Last Name | Play Count |
|---------|------------|-----------|------------|
| 49 | Chloe | Cuevas | 42 |
| 97 | Kate | Harrell | 32 |
| 80 | Tegan | Levine | 31 |
| 44 | Aleena | Kirby | 21 |
| 73 | Jacob | Klein | 18 |

</details>

<details>
<summary><strong>Top 10 Locations by Song Plays</strong></summary>

| Location | Play Count |
|----------|------------|
| San Francisco-Oakland-Hayward, CA | 42 |
| Lansing-East Lansing, MI | 32 |
| Portland-South Portland, ME | 31 |
| Waterloo-Cedar Falls, IA | 21 |
| Tampa-St. Petersburg-Clearwater, FL | 18 |

</details>

---

## Why This Project Matters

This project demonstrates end-to-end **cloud data warehouse engineering** — not just SQL, but the full lifecycle of getting analytics-ready data into production:

| Skill Area | Evidence in This Repo |
|------------|----------------------|
| **Dimensional modeling** | Star schema with conformed dimensions and a clearly defined fact grain |
| **Cloud platform fluency** | S3, IAM, Redshift cluster management via boto3 |
| **ETL / ELT design** | Staging layer, COPY-based load, SQL-driven transformation |
| **Performance engineering** | Distribution styles, sort keys, and query timing validation |
| **Infrastructure as Code** | Programmatic provisioning and teardown of AWS resources |
| **Operational awareness** | Load error inspection, connection testing, cost-conscious teardown |
| **Software engineering** | Modular query definitions, configuration separation, documented scripts |

For hiring managers and recruiters: this is representative of the work I do on analytics platform teams — translating raw product telemetry into governed, queryable datasets that unlock business decisions.

---

<div align="center">

**Built with purpose. Designed for scale.**

If this project resonates with the kind of data engineering work you're hiring for, I'd welcome a conversation.

</div>
