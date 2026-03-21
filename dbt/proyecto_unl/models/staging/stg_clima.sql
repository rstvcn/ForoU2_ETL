{{ config(materialized='view') }}

select
    id,
    ciudad,
    pais,
    temperatura_actual                              as temperatura_c,
    round(temperatura_actual * 9.0/5.0 + 32, 2)    as temperatura_f,
    humedad                                         as humedad_pct,
    upper(clima_descripcion)                        as clima_descripcion,
    fecha_carga::timestamp                          as fecha_carga
from raw.clima
where ciudad is not null
  and temperatura_actual is not null
