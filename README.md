Here’s the final **clean version** of your README with your contributor details included at the end — clear, well-structured, and ready for GitHub or production documentation.

---

# Malaria Data Pipeline – Automated ETL System

An Apache Airflow–based automated ETL pipeline that synchronizes malaria surveillance data from PostgreSQL to Elasticsearch for real-time analytics in Kibana.

Whenever new or updated data is detected in PostgreSQL, the system automatically extracts, transforms, and loads (ETL) it into Elasticsearch — enabling continuous insights and visualization dashboards.

---

## Overview

### What the Pipeline Does

* **Automatic Synchronization:** Detects and syncs new malaria records from PostgreSQL every 15 minutes.
* **Change Detection:** Processes only modified or newly added data based on timestamps (`created_at` / `updated_at`).
* **Real-Time Analytics:** Updates Elasticsearch indices used by Kibana dashboards automatically.
* **Multi-Region Support:** Dynamically detects and processes all available health-center datasets (e.g., Bugesera, Kamabuye, Nyamata).

---

## Data Flow

```
PGAdmin (Add/Update Data)
      ↓
PostgreSQL (timestamp tracked)
      ↓
Airflow (runs every 15 min)
      ↓
Validation → Extract → Transform → Clean GeoJSON
      ↓
Elasticsearch (indexed & searchable)
      ↓
Kibana (real-time dashboards)
```

---

## Core Features

### 1. Intelligent Change Detection

* **Dynamic Area Discovery:** Finds all health-center datasets automatically.
* **Timestamp Validation:** Detects changes using `created_at` / `updated_at` columns.
* **Incremental Updates:** Processes only new or changed records.
* **Skip Logic:** Skips pipeline runs if no changes detected.
* **Detailed Reporting:** Logs areas and record counts with detected changes.

Example log:

```
==================================================
CHECKING FOR NEW DATA
==================================================
Last run: 2025-10-03 14:00:00+00:00
Discovered areas: ['bugesera_kamabuye', 'nyamata']

bugesera_kamabuye: 62 new records
nyamata: 25 new records
Total new/updated: 87
==================================================
→ Pipeline continues with processing
```

### 2. Validation Logic

`check_for_new_data()` performs:

```python
# 1. Retrieve last pipeline run time
last_run = Variable.get("last_pipeline_run")

# 2. Discover areas dynamically
#    Finds all tables matching hc_raw_% pattern

# 3. Validate per table
SELECT COUNT(*) FROM hc_raw_bugesera_kamabuye
WHERE created_at > '2025-10-03 14:00:00+00:00';
```

Decision outcomes:

* New records → Pipeline proceeds
* No changes → Pipeline skipped (efficient)
* Errors → Logged, pipeline continues (fail-safe)

---

## Prerequisites

* Docker & Docker Compose installed
* PostgreSQL database with timestamp columns
* Elasticsearch + Kibana running
* Minimum 4 GB RAM
* Ubuntu/Linux server with SSH access

---

## Installation

### 1. Copy Project to Server

```bash
# From your local machine
tar -czf airflow-project.tar.gz airflow-project
scp airflow-project.tar.gz ericm@your-server:~/Geo-Automation-App/

# On server
ssh ericm@your-server
cd ~/Geo-Automation-App
tar -xzf airflow-project.tar.gz
cd airflow-project
```

### 2. Configure Environment

```bash
cp .env.example .env
nano .env
```

Update:

```bash
PG_HOST=localhost
PG_NAME=data_pipeline_hc_staging_db
PG_USER=postgres
PG_PASS=your_password
ES_HOST=localhost
ES_PORT=9200
ES_USER=elastic
ES_PASSWORD=your_password
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=secure_pass
AIRFLOW__CORE__FERNET_KEY=generated_key
```

On Linux, always use `localhost` instead of `host.docker.internal`.

### 3. Adjust `docker-compose.yml`

Ensure DB and ES hosts are set to `localhost`.

### 4. Set Permissions

```bash
mkdir -p logs dags plugins config
sudo chown -R $USER:$USER .
chmod -R 755 .
```

### 5. Deploy Containers

```bash
docker-compose up -d
docker-compose logs -f airflow-init   # monitor startup
docker-compose ps                     # verify running services
```

Expected:

```
airflow-webserver    running
airflow-scheduler    running
postgres             running
redis                running
```

---

## Airflow Configuration

### Access Web UI

Visit: `http://your-server-ip:8080`
Login using credentials from `.env`.

### Create PostgreSQL Connection

In Airflow UI → Admin → Connections → +

| Field         | Value                       |
| ------------- | --------------------------- |
| Connection Id | `my_postgres`               |
| Type          | Postgres                    |
| Host          | localhost                   |
| Schema        | data_pipeline_hc_staging_db |
| Login         | postgres                    |
| Password      | your password               |
| Port          | 5433                        |

---

### Adjust DAG Schedule

Edit `dags/malaria_HC_data_pipeline.py`:

```python
@dag(
  dag_id="malaria_health_centre_data_pipeline_complete_fixed",
  schedule="*/15 * * * *",  # every 15 minutes
  catchup=False,
)
```

---

### Disable Testing Mode

In Airflow UI → Admin → Variables
Set `enable_testing_mode = false` to activate smart validation.

---

## Usage

### Automatic Mode

Runs every 15 minutes:

1. Checks timestamps in PostgreSQL
2. Detects new records
3. Extracts → Transforms → Loads to Elasticsearch
4. Updates `last_pipeline_run`

No manual action is needed — just insert data in PGAdmin.

### Manual Run

In Airflow UI → DAGs → `malaria_health_centre_data_pipeline_complete_fixed` → Trigger

### Force Run (Testing Mode)

```bash
docker-compose exec airflow-webserver airflow variables set enable_testing_mode true
# To disable:
docker-compose exec airflow-webserver airflow variables set enable_testing_mode false
```

---

## Monitoring

```bash
# Scheduler logs
docker-compose logs -f airflow-scheduler
# Worker logs
docker-compose logs -f airflow-worker
# All logs
docker-compose logs -f
```

Or via Airflow UI: DAG → Run → check_for_new_data → Logs

---

## Example Results

When changes detected:

```
Areas with changes: ['bugesera_kamabuye']
Total new/updated: 62
Pipeline continues...
```

When no new data:

```
Areas with changes: []
Total new/updated: 0
→ AirflowSkipException: Pipeline skipped
```

Success summary:

```json
{
  "pipeline_status": "SUCCESS",
  "records_processed": 2647,
  "kibana_ready": true,
  "timestamp": "2025-10-03T15:45:00+00:00"
}
```

---

## Kibana Setup

1. Open `http://your-server-ip:5601`
2. Go to Stack Management → Index Patterns → Create
3. Pattern: `malaria_*`
4. Time field: `@timestamp`
5. Save and explore in Discover

Example queries:

* High-risk villages:

  ```json
  {"range":{"positivity_rate":{"gte":0.15}}}
  ```
* Recent 7 days:

  ```json
  {"range":{"@timestamp":{"gte":"now-7d/d"}}}
  ```

---

## Database Requirements

Tables must include:

```sql
created_at TIMESTAMP DEFAULT NOW(),
updated_at TIMESTAMP DEFAULT NOW()
```

Add if missing:

```sql
ALTER TABLE your_table ADD COLUMN created_at TIMESTAMP DEFAULT NOW();
ALTER TABLE your_table ADD COLUMN updated_at TIMESTAMP DEFAULT NOW();
```

---

## Project Structure

```
airflow-project/
├── dags/                         # DAGs (main logic)
├── plugins/
│   ├── malaria_config/           # DB & table discovery
│   ├── malaria_operators/        # ETL operators
│   └── malaria_utils/            # Data cleaning utils
├── docker-compose.yml
├── requirements.txt
├── .env / .env.example
└── logs/ , config/
```

---

## Security Best Practices

* Replace all default passwords in `.env`
* Generate a new Fernet key:

  ```bash
  python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
  ```
* Add `.env` to `.gitignore`
* Restrict Airflow and Kibana access via firewall
* Use HTTPS for production

---

## Maintenance

```bash
# Clean Airflow logs (monthly)
docker-compose exec airflow-webserver airflow db clean --days 30

# Optimize Elasticsearch indices (weekly)
curl -X POST "localhost:9200/malaria_*/_forcemerge?max_num_segments=1"

# Update containers (quarterly)
docker-compose pull && docker-compose down && docker-compose up -d

# Backup config
tar -czf airflow-backup-$(date +%Y%m%d).tar.gz .env docker-compose.yml dags/ plugins/
```

---

## Performance Tuning

`.env` parameters:

```bash
AIRFLOW__CORE__PARALLELISM=8
AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=4
```

In `postgres_extractor.py`:

```python
# Increase record limit for large tables
LIMIT 50000
```

---

## Common Commands

```bash
docker-compose restart
docker-compose down
docker-compose logs -f
docker-compose down -v && docker-compose up -d
docker-compose exec airflow-webserver bash
docker-compose exec airflow-webserver airflow dags list
docker-compose exec airflow-webserver airflow dags trigger malaria_health_centre_data_pipeline_complete_fixed
docker-compose exec airflow-webserver airflow variables list
```

---

## Version Information

**Version:** 8.0
**Status:** Production Ready
**Last Updated:** October 2025
**License:** MIT

---

## Contributor

**Eric Maniraguha**
[LinkedIn Profile](https://www.linkedin.com/in/ericmaniraguha/)

---

Would you like me to add a short **“Quick Start”** section at the very top (for example: 4 steps to get it running) so users can deploy it fast without scrolling through the full documentation?
