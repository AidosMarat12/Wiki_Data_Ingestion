# Wikimedia Live Change Intelligence Platform

## 1. Project Purpose

Build a real-time analytics platform that ingests live Wikimedia edit events, stores them in Kafka, lands them into Iceberg for historical analysis, and queries both live and historical data through Trino.

This project demonstrates how a data engineering stack handles:

- live event ingestion
- streaming-to-lakehouse data flow
- federated SQL analytics
- real-time plus historical reporting

## 2. Real Problem This Project Solves

Large streams of public events are hard to analyze in one place because:

- live events arrive continuously
- historical trends need durable storage
- analysts want SQL, not custom code, to investigate activity
- teams need both "what is happening right now?" and "how does it compare to the past?"

This project solves that by creating a single analytics layer over:

- live Wikimedia change events
- historical fact tables in Iceberg
- optional reference tables for enrichment later

## 3. Why This Is a Good Data Engineering Project

It gives hands-on practice with:

- Kafka as the streaming backbone
- Trino as the SQL query layer
- Iceberg as the analytical table format
- schema design for event data
- near-real-time and historical reporting

It also avoids fake toy examples because the upstream data is truly live and public.

## 4. Primary Use Cases

The platform should answer questions like:

- Which Wikimedia projects have the highest edit volume right now?
- Which pages suddenly spike in edits?
- What percentage of edits come from bots versus humans?
- Which users or pages are associated with frequent reverts?
- How does the last 10 minutes compare with the last 7 days?

## 5. Core Architecture

1. Wikimedia EventStreams emits live recent change events.
2. A Python producer/collector reads the stream and publishes records to Kafka.
3. Kafka stores the raw event stream in one or more topics.
4. A sink/consumer writes cleaned records into Iceberg tables.
5. Trino queries Kafka for fresh events and Iceberg for historical analytics.
6. A BI tool or SQL client visualizes trends and anomalies.

## 6. MVP Scope

Keep the first version intentionally small.

### Data source

- Wikimedia Recent Change live stream

### Kafka topics

- `wikimedia.recentchange.raw`
- `wikimedia.recentchange.cleaned`

### Iceberg tables

- `bronze_recentchange_raw`
- `silver_recentchange_cleaned`

### Initial analytics

- edits per minute
- edits by wiki
- bot vs non-bot edits
- anonymous vs logged-in edits
- top pages by recent edit count

## 7. Suggested Tech Stack

- `Kafka` for event streaming
- `Trino` for SQL queries
- `Iceberg` for table management
- `MinIO` for S3-compatible local object storage
- `PostgreSQL` for Trino metastore support if needed later
- `Python` for stream ingestion and sink jobs
- `Docker Compose` for local orchestration
- `Metabase` or `Superset` for dashboards later

## 8. Phase-by-Phase Roadmap

### Phase 1: Project Definition

Goal:
- lock the MVP and architecture

Deliverables:
- project brief
- event schema draft
- folder structure

### Phase 2: Local Platform Setup

Goal:
- run the minimum stack locally

Deliverables:
- `docker-compose.yml`
- Kafka broker
- Trino coordinator
- MinIO
- Iceberg catalog configuration

Success criteria:
- all services start locally
- Trino UI is reachable

### Phase 3: Live Ingestion

Goal:
- capture live Wikimedia events into Kafka

Deliverables:
- Python ingestion script
- raw topic creation
- basic logging and reconnect behavior

Success criteria:
- Kafka receives continuous live messages
- sample events can be inspected

### Phase 4: Query Live Data With Trino

Goal:
- expose Kafka topics to SQL

Deliverables:
- Trino Kafka catalog config
- topic-to-table mapping
- starter SQL queries

Success criteria:
- query recent events from Trino
- count edits per minute and by wiki

### Phase 5: Land Historical Data Into Iceberg

Goal:
- move from stream-only visibility to durable analytics

Deliverables:
- raw-to-bronze ingestion flow
- cleaned silver table
- partition strategy

Success criteria:
- new events appear in Iceberg
- Trino can query historical tables

### Phase 6: Analytics Layer

Goal:
- produce useful metrics and investigation queries

Deliverables:
- reusable SQL models/views
- trend queries
- anomaly-style queries

Success criteria:
- compare current activity with historical baselines
- identify spikes, bots, and anonymous activity

### Phase 7: Dashboard and Polish

Goal:
- make the project demo-friendly and portfolio-ready

Deliverables:
- dashboard screenshots or BI setup
- README with setup steps
- architecture diagram
- known limitations and future work

Success criteria:
- another person can run the stack and reproduce the demo

## 9. Data Model Ideas

Important event fields to capture first:

- `id`
- `type`
- `wiki`
- `title`
- `timestamp`
- `bot`
- `user`
- `server_name`
- `server_url`
- `comment`
- `length`
- `revision`

Derived columns for analytics:

- `event_time`
- `event_date`
- `is_anonymous`
- `change_size`
- `namespace`

## 10. Risks and Design Choices

### Why use EventStreams instead of polling RecentChanges?

Because EventStreams behaves like a true live feed and better matches Kafka's event-driven model.

### Why keep both Kafka and Iceberg?

- Kafka is great for live ingestion and short-term replay
- Iceberg is better for durable historical analytics

### Why use Trino here?

Because it can query:

- live Kafka data
- historical Iceberg data
- future reference sources in one SQL layer

## 11. First Build Step

The first implementation step is:

Create the project skeleton and local infrastructure definition.

That means next we should build:

- folder structure
- `docker-compose.yml`
- service configs for Kafka, Trino, and MinIO

## 12. Stretch Goals

- add Schema Registry and Avro
- detect revert-heavy pages
- enrich pages with wiki metadata
- add anomaly detection
- measure ingestion lag
- add dbt models on top of Trino
