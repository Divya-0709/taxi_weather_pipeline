# 🌦️ Airflow Weather ETL Pipeline

##Overview

This project demonstrates an end-to-end ETL pipeline built using Apache Airflow running in Docker.

The pipeline extracts real-time weather data for multiple Indian cities using the OpenWeatherMap API, validates the data, and loads it into a database.

---

##ech Stack

* Apache Airflow
* Docker
* Python
* Pandas
* SQLAlchemy
* OpenWeatherMap API

---

##Pipeline Workflow

1. Extract weather data from API
2. Transform & structure data
3. Load into database
4. Validate data quality

---

##Output

The pipeline stores:

* Temperature
* Humidity
* Wind speed
* Weather description
* Timestamp

---

##How to Run

```bash
docker compose up -d
```

Access Airflow UI:
http://localhost:8080

---

##DAG Structure

extract_weather → validate_data

---

##Screenshots

(Add Airflow UI + database output screenshots here)

---

##Key Learnings

* Workflow orchestration using Airflow
* Docker-based deployment
* API data ingestion
* Data validation & pipeline design
