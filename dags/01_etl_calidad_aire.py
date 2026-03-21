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
    dag_id='01_etl_calidad_aire',
    default_args=default_args,
    start_date=datetime(2026, 2, 14),
    schedule_interval='@daily',
    catchup=False,
    tags=['etl', 'air_quality', 'calidad_aire']
)
def air_quality_etl():

    BASE_DIR = '/opt/airflow/dags/data_lake/air_quality'
    API_KEY  = "f270e6944923e5b76493372838b6f627"
    CITY     = "Loja,EC"
    DB_CONN  = "postgresql+psycopg2://user_dbt:password_dbt@postgres_warehouse/db_warehouse"

    @task
    def obtener_coordenadas() -> dict:
        print(f"Obteniendo coordenadas para: {CITY}")
        url = f"https://api.openweathermap.org/geo/1.0/direct?q={CITY}&limit=1&appid={API_KEY}"
        response = requests.get(url)
        response.raise_for_status()
        datos_geo = response.json()

        lat    = datos_geo[0]['lat']
        lon    = datos_geo[0]['lon']
        nombre = datos_geo[0]['name']

        print(f"Coordenadas: {nombre} lat={lat}, lon={lon}")
        print(json.dumps(datos_geo, indent=4))
        return {"lat": lat, "lon": lon, "ciudad": nombre}

    @task
    def extraer_api_y_explorar(coordenadas: dict) -> str:
        lat    = coordenadas['lat']
        lon    = coordenadas['lon']
        ciudad = coordenadas['ciudad']

        print(f"Solicitando calidad del aire para: {ciudad} (lat={lat}, lon={lon})")
        url = f"https://api.openweathermap.org/data/2.5/air_pollution?lat={lat}&lon={lon}&appid={API_KEY}"
        response = requests.get(url)
        response.raise_for_status()
        datos_json = response.json()
        datos_json['ciudad'] = ciudad

        print("\n" + "="*50)
        print("ESTRUCTURA DEL JSON RECIBIDO (RAW DATA):")
        print(json.dumps(datos_json, indent=4))
        print("="*50)

        os.makedirs(f"{BASE_DIR}/raw", exist_ok=True)
        raw_path = f"{BASE_DIR}/raw/aire_crudo.json"
        with open(raw_path, 'w') as f:
            json.dump(datos_json, f)
        return raw_path

    @task
    def transformar_datos(raw_path: str) -> str:
        print(f"Leyendo archivo crudo desde: {raw_path}")
        with open(raw_path, 'r') as f:
            datos = json.load(f)

        medicion  = datos['list'][0]
        tabla_aqi = {1: 'Buena', 2: 'Aceptable', 3: 'Moderada', 4: 'Mala', 5: 'Muy mala'}
        aqi_valor = medicion['main']['aqi']

        diccionario_plano = {
            'ciudad':          datos['ciudad'],
            'fecha_registro':  datetime.utcfromtimestamp(medicion['dt']).strftime('%Y-%m-%d %H:%M:%S'),
            'fecha_carga':     datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S'),
            'aqi':             aqi_valor,
            'aqi_descripcion': tabla_aqi.get(aqi_valor, 'N/A'),
            'co':              medicion['components']['co'],
            'no':              medicion['components']['no'],
            'no2':             medicion['components']['no2'],
            'o3':              medicion['components']['o3'],
            'so2':             medicion['components']['so2'],
            'pm2_5':           medicion['components']['pm2_5'],
            'pm10':            medicion['components']['pm10'],
            'nh3':             medicion['components']['nh3'],
        }

        df = pd.DataFrame([diccionario_plano])
        print("\nDATOS TRANSFORMADOS:")
        print(df.to_string())

        os.makedirs(f"{BASE_DIR}/clean", exist_ok=True)
        clean_path = f"{BASE_DIR}/clean/aire_limpio.parquet"
        df.to_parquet(clean_path, index=False)
        return clean_path

    @task
    def cargar_datos(clean_path: str):
        from sqlalchemy import create_engine, text
        print(f"Cargando al Data Warehouse desde: {clean_path}")
        df_final = pd.read_parquet(clean_path)
        engine   = create_engine(DB_CONN)

        with engine.begin() as conn:
            conn.execute(text("CREATE SCHEMA IF NOT EXISTS raw"))
            conn.execute(text("""
                CREATE TABLE IF NOT EXISTS raw.aire (
                    id               SERIAL PRIMARY KEY,
                    ciudad           VARCHAR(100),
                    fecha_registro   TIMESTAMP,
                    fecha_carga      TIMESTAMP,
                    aqi              INTEGER,
                    aqi_descripcion  VARCHAR(50),
                    co               NUMERIC(10,2),
                    no               NUMERIC(10,2),
                    no2              NUMERIC(10,2),
                    o3               NUMERIC(10,2),
                    so2              NUMERIC(10,2),
                    pm2_5            NUMERIC(10,2),
                    pm10             NUMERIC(10,2),
                    nh3              NUMERIC(10,2)
                )
            """))

        df_final.to_sql('aire', con=engine, schema='raw', if_exists='append', index=False)
        print(f"\nCARGA EXITOSA en raw.aire ({len(df_final)} fila(s))")
        print(df_final.to_string())

    coordenadas     = obtener_coordenadas()
    archivo_json    = extraer_api_y_explorar(coordenadas)
    archivo_parquet = transformar_datos(archivo_json)
    cargar_datos(archivo_parquet)

dag_instance = air_quality_etl()
