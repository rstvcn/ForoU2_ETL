{{ config(materialized='view') }}

select
    ciudad_id                       as nombre_ciudad,
    indice_ica,
    particulas_pm25,
    case
        when particulas_pm25 <= 12  then 'Bueno'
        when particulas_pm25 <= 35  then 'Moderado'
        when particulas_pm25 <= 55  then 'Danino para grupos sensibles'
        else                             'Danino'
    end as categoria_pm25
from {{ source('semillas', 'calidad_aire') }}
