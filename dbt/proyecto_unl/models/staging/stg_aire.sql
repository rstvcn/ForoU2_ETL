{{ config(materialized='view') }}

select
    id,
    ciudad,
    fecha_registro::timestamp                       as fecha_medicion,
    fecha_carga::timestamp                          as fecha_carga,
    aqi,
    aqi_descripcion,
    co, no, no2, o3, so2, pm2_5, pm10, nh3,
    case
        when pm2_5 <= 10  then 'Seguro'
        when pm2_5 <= 25  then 'Moderado'
        when pm2_5 <= 50  then 'Alto'
        else                   'Peligroso'
    end as riesgo_pm25
from raw.aire
where ciudad is not null
