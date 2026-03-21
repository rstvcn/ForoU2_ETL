{{ config(materialized='table') }}

with clima as (
    select * from {{ ref('stg_clima') }}
),
resumen as (
    select
        ciudad,
        pais,
        count(*)                        as total_registros,
        round(avg(temperatura_c), 2)    as temp_promedio_c,
        round(min(temperatura_c), 2)    as temp_minima_c,
        round(max(temperatura_c), 2)    as temp_maxima_c,
        round(avg(humedad_pct), 1)      as humedad_promedio,
        max(fecha_carga)                as ultima_actualizacion
    from clima
    group by ciudad, pais
)
select
    r.*,
    c.clima_descripcion     as ultimo_clima,
    c.temperatura_c         as ultima_temp_c,
    c.temperatura_f         as ultima_temp_f
from resumen r
left join clima c
    on r.ciudad = c.ciudad
    and c.fecha_carga = r.ultima_actualizacion
