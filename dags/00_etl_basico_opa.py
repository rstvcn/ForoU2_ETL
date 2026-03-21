from airflow.decorators import dag, task
from datetime import datetime, timedelta
import pandas as pd
import requests
import json
import os

default_args = {
    'owner': 'maestria_bigdata',
    'retries': 1,
    'retry_delay': timedelta(minutes=1)
}

@dag(
    dag_id='00_etl_basico_opa',
    default_args=default_args,
    start_date=datetime(2026, 2, 14),
    schedule_interval='@daily',
    catchup=False,
    tags=['etl', 'weather', 'clima']
)
def simple_weather_etl():

    BASE_DIR = '/opt/airflow/dags/data_lake/simple_weather'
    API_KEY  = "f270e6944923e5b76493372838b6f627"
    CITY     = "Loja,EC"
    DB_CONN  = "postgresql+psycopg2://user_dbt:password_dbt@postgres_warehouse/db_warehouse"

    @task
    def extraer_api_y_explorar() -> str:
        print(f"Solicitando clima actual para: {CITY}")
        url = f"https://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}&units=metric"
        response = requests.get(url)
        response.raise_for_status()
        datos_json = response.json()

        print("\n" + "="*50)
        print("ESTRUCTURA DEL JSON RECIBIDO (RAW DATA):")
        print(json.dumps(datos_json, indent=4))
        print("="*50 + "\n")

        os.makedirs(f"{BASE_DIR}/raw", exist_ok=True)
        raw_path = f"{BASE_DIR}/raw/clima_crudo.json"
        with open(raw_path, 'w') as f:
            json.dump(datos_json, f)
        return raw_path

    @task
    def transformar_datos(raw_path: str) -> str:
        print(f"Leyendo archivo crudo desde: {raw_path}")
        with open(raw_path, 'r') as f:
            datos = json.load(f)

        diccionario_plano = {
            'ciudad':             datos['name'],
            'pais':               datos['sys']['country'],
            'temperatura_actual': datos['main']['temp'],
            'humedad':            datos['main']['humidity'],
            'clima_descripcion':  datos['weather'][0]['main'],
            'fecha_carga':        datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S'),
        }

        df = pd.DataFrame([diccionario_plano])
        print("\nDATOS TRANSFORMADOS:")
        print(df.to_string())

        os.makedirs(f"{BASE_DIR}/clean", exist_ok=True)
        clean_path = f"{BASE_DIR}/clean/clima_limpio.parquet"
        df.to_parquet(clean_path, index=False)
        return clean_path

    @task
    def cargar_datos(clean_path: str):
        from sqlalchemy import create_engine, text
        print(f"Cargando al Data Warehouse desde: {clean_path}")
        df_final = pd.read_parquet(clean_path)
        engine = create_engine(DB_CONN)

        with engine.begin() as conn:
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS raw"))
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS raw.clima (
                    id                 SERIAL PRIMARY KEY,
                    ciudad             VARCHAR(100),
                    pais               VARCHAR(10),
                    temperatura_actual NUMERIC(5,2),
                    humedad            INTEGER,
                    clima_descripcion  VARCHAR(100),
                    fecha_carga        TIMESTAMP
                )
            """))

        df_final.to_sql('clima', con=engine, schema='raw', if_exists='append', index=False)
        print(f"\nCARGA EXITOSA en raw.clima ({len(df_final)} fila(s))")
        print(df_final.to_string())

    archivo_json    = extraer_api_y_explorar()
    archivo_parquet = transformar_datos(archivo_json)
    cargar_datos(archivo_parquet)

dag_instance = simple_weather_etl()
