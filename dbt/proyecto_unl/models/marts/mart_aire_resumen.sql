{{ config(materialized='table') }}

with aire as (
    select * from {{ ref('stg_aire') }}
),
resumen as (
    select
        ciudad,
        count(*)                    as total_mediciones,
        round(avg(aqi), 2)          as aqi_promedio,
        min(aqi)                    as aqi_minimo,
        max(aqi)                    as aqi_maximo,
        round(avg(pm2_5), 2)        as pm25_promedio,
        round(avg(pm10), 2)         as pm10_promedio,
        round(avg(o3), 2)           as o3_promedio,
        round(avg(no2), 2)          as no2_promedio,
        max(fecha_carga)            as ultima_actualizacion
    from aire
    group by ciudad
)
select
    r.*,
    a.aqi_descripcion           as ultima_categoria_aqi,
    a.riesgo_pm25               as ultimo_riesgo_pm25,
    a.fecha_medicion            as ultima_medicion
from resumen r
left join aire a
    on r.ciudad = a.ciudad
    and a.fecha_carga = r.ultima_actualizacion
