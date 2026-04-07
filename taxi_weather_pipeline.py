from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import pandas as pd
from sqlalchemy import create_engine

default_args = {
    "owner": "divya",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

DB_URL = "mysql+pymysql://root:Saibaba%402025@192.168.0.107:3306/taxi_db"

def extract_weather(**context):
    API_KEY = "ce89fa57f4bdd7802284e3106372fd79"
    cities = ["Chennai", "Mumbai", "Delhi", "Bangalore", "Hyderabad"]
    records = []
    for city in cities:
        url = f"http://api.openweathermap.org/data/2.5/weather?q={city}&appid={API_KEY}&units=metric"
        r = requests.get(url)
        data = r.json()
        records.append({
            "city": city,
            "temperature_c": data["main"]["temp"],
            "humidity_pct": data["main"]["humidity"],
            "wind_speed_ms": data["wind"]["speed"],
            "weather_desc": data["weather"][0]["description"],
            "fetched_at": datetime.now()
        })
        print(f"Fetched {city}: {data['main']['temp']}C")
    engine = create_engine(DB_URL)
    df = pd.DataFrame(records)
    df.to_sql("raw_weather_data", engine, if_exists="append", index=False)
    print(f"Loaded {len(df)} records")

def validate_data(**context):
    engine = create_engine(DB_URL)
    df = pd.read_sql(
        "SELECT * FROM raw_weather_data ORDER BY fetched_at DESC LIMIT 5",
        engine
    )
    assert len(df) > 0, "No data found"
    assert df["temperature_c"].between(-50, 60).all(), "Temperature out of range"
    assert df["humidity_pct"].between(0, 100).all(), "Humidity out of range"
    print("All validations passed")
    print(df.to_string())

with DAG(
    dag_id="weather_pipeline",
    default_args=default_args,
    description="Extract weather data, validate, load to MySQL",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["weather", "etl"],
) as dag:
    extract = PythonOperator(
        task_id="extract_weather",
        python_callable=extract_weather
    )
    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data
    )
    extract >> validate