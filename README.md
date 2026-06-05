# ⛅ Automated Weather ETL Pipeline

A production-grade ETL pipeline orchestrated with Apache Airflow running in Docker. Extracts real-time weather data for 5 Indian cities via REST API, validates data quality, and loads to MySQL on a daily schedule.

---

## Business Problem

Weather data is time-sensitive and must be collected reliably every day without manual intervention. This pipeline demonstrates automated data collection with built-in quality gates — if data fails validation, the pipeline stops and flags the issue rather than silently loading bad data.

---

## Architecture

```
OpenWeatherMap API (5 cities, live data)
          │
          ▼
   Airflow DAG (@daily schedule)
          │
    ┌─────┴──────┐
    │            │
extract_weather  │
(PythonOperator) │
    │            │
    ▼            │
validate_data ◄──┘
(PythonOperator)
    │
    ▼
MySQL → raw_weather_data table
```

---

## Tech Stack

| Tool | Purpose |
|---|---|
| Apache Airflow 2.9 | Pipeline orchestration |
| Docker + Docker Compose | Containerised Airflow stack |
| Python 3.12 | ETL logic |
| requests | API calls |
| pandas + SQLAlchemy | Data processing and DB writes |
| MySQL 8.0 | Data storage |
| OpenWeatherMap API | Weather data source (free tier) |

---

## Pipeline Tasks

### Task 1: `extract_weather`
- Calls OpenWeatherMap `/weather` endpoint for 5 cities: Chennai, Mumbai, Delhi, Bangalore, Hyderabad
- Extracts: temperature (°C), humidity (%), wind speed (m/s), weather description
- Appends timestamped records to MySQL

### Task 2: `validate_data`
- Asserts row count > 0
- Validates temperature is within realistic range (−50°C to 60°C)
- Validates humidity is within 0–100%
- Fails pipeline loudly if any assertion fails — bad data never silently passes

**Task dependency:** `extract_weather >> validate_data`

---

## Docker Stack Components

| Container | Role |
|---|---|
| airflow-webserver | Airflow UI at localhost:8080 |
| airflow-scheduler | DAG scheduling engine |
| airflow-worker | Task execution (Celery) |
| airflow-triggerer | Deferred task handling |
| postgres | Airflow metadata database |
| redis | Celery message broker |

---

## Data Schema

```sql
CREATE TABLE raw_weather_data (
    city           VARCHAR(100),
    temperature_c  FLOAT,
    humidity_pct   INT,
    wind_speed_ms  FLOAT,
    weather_desc   VARCHAR(200),
    fetched_at     DATETIME
);
```

Sample data:
| city | temperature_c | humidity_pct | wind_speed_ms | weather_desc | fetched_at |
|---|---|---|---|---|---|
| Chennai | 34.18 | 69 | 6.17 | scattered clouds | 2026-04-08 07:08:49 |
| Mumbai | 31.99 | 51 | 4.12 | smoke | 2026-04-08 07:08:49 |
| Delhi | 25.05 | 50 | 1.54 | haze | 2026-04-08 07:08:49 |

---

## Project Structure

```
taxi_weather_pipeline/
├── dags/
│   └── taxi_weather_pipeline.py   # Main DAG file
├── logs/                          # Airflow task logs
├── plugins/                       # Custom Airflow plugins
├── docker-compose.yaml            # Full Airflow stack
├── .env                           # AIRFLOW_UID (gitignored)
├── .gitignore
└── README.md
```

---

## Setup & Run

```bash
# 1. Clone the repo
git clone git@github.com:Divya-0709/taxi_weather_pipeline.git
cd taxi_weather_pipeline

# 2. Set Airflow UID
echo "AIRFLOW_UID=$(id -u)" > .env

# 3. Create required folders
mkdir -p dags logs plugins

# 4. Initialise Airflow
docker compose up airflow-init

# 5. Start all services
docker compose up -d

# 6. Open Airflow UI
# http://localhost:8080
# Username: airflow | Password: airflow

# 7. Add your API key
# Edit dags/taxi_weather_pipeline.py
# Replace API_KEY value with your OpenWeatherMap key
# Free key: https://openweathermap.org/api

# 8. Trigger the DAG
# Find weather_pipeline in the UI → Toggle ON → Trigger DAG
```

---

## Key Engineering Decisions

**Why Docker?** Ensures the pipeline runs identically on any machine 

**Why validate after extract?** Catching bad data at ingestion time is cheaper than discovering it downstream after it's been used in reports.

**Why Celery executor?** Scales to multiple workers when pipeline volume grows — same architecture used in production Airflow deployments.

---

## Author

**Divya Palanikumar**
Analytics Engineer | ex-Senior SQE (10 years)
[GitHub](https://github.com/Divya-0709) · [Email](mailto:palanikumardivya92@gmail.com)
