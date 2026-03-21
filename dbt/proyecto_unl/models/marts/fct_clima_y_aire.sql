{{ config(materialized='table') }}

with clima as (
    select
        ciudad, pais,
        temperatura_c, temperatura_f,
        humedad_pct, clima_descripcion, fecha_carga
    from {{ ref('stg_clima') }}
),
calidad_aire as (
    select
        nombre_ciudad, indice_ica, particulas_pm25, categoria_pm25
    from {{ ref('stg_calidad_aire') }}
)
select
    c.ciudad,
    c.pais,
    c.temperatura_c,
    c.temperatura_f,
    c.humedad_pct,
    c.clima_descripcion,
    ca.indice_ica,
    ca.particulas_pm25,
    {{ clasificacion_aire('ca.indice_ica') }}   as categoria_calidad_aire,
    ca.categoria_pm25,
    c.fecha_carga
from clima c
inner join calidad_aire ca
    on lower(trim(c.ciudad)) = lower(trim(ca.nombre_ciudad))
