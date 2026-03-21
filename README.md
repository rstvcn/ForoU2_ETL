# Proyecto ETL — Taller Big Data UNL

## Requisito previo
- Docker Desktop instalado y corriendo

## Pasos para levantar el proyecto

### 1. Abrir PowerShell en esta carpeta y ejecutar:
```
docker compose up -d
```

### 2. Esperar ~3 minutos y verificar:
```
docker compose ps
```
Todos los servicios deben aparecer como "running" o "healthy".

### 3. Abrir Airflow en el navegador:
```
http://localhost:8080
Usuario:    airflow
Contraseña: airflow
```

### 4. Ejecutar los DAGs en orden:
- 00_test_etl          → prueba de conectividad
- 00_etl_basico_opa    → extrae clima y carga raw.clima
- 01_etl_calidad_aire  → extrae calidad del aire y carga raw.aire

### 5. Ejecutar los modelos dbt (desde PowerShell):
```
docker exec -it taller_etl-airflow-webserver-1 bash
cd /opt/airflow/dbt/proyecto_unl
dbt seed  --profiles-dir /opt/airflow/dbt
dbt run   --profiles-dir /opt/airflow/dbt
dbt test  --profiles-dir /opt/airflow/dbt
```

## Credenciales
| Sistema             | URL/Host  | Puerto | Usuario    | Contraseña   | BD           |
|---------------------|-----------|--------|------------|--------------|--------------|
| Airflow UI          | localhost | 8080   | airflow    | airflow      | —            |
| PostgreSQL Warehouse| localhost | 5433   | user_dbt   | password_dbt | db_warehouse |

## Tablas generadas en db_warehouse
- raw.clima              → datos de clima (cargados por Airflow)
- raw.aire               → datos de calidad del aire (cargados por Airflow)
- public.stg_clima       → vista limpia de clima
- public.stg_aire        → vista limpia de calidad del aire
- public.stg_calidad_aire → vista de la semilla ICA
- public.mart_clima_resumen   → resumen historico de clima
- public.mart_aire_resumen    → resumen historico de calidad del aire
- public.fct_clima_y_aire     → tabla de hechos cruzada (panel de control)
