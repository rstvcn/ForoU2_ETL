{#
    clasificacion_aire(indice_ica)
    Macro Jinja — principio DRY
    Clasifica el Indice de Calidad del Aire (ICA):
      <= 50   -> 'Bueno'
      51-100  -> 'Moderado'
      > 100   -> 'Danino'
#}
{% macro clasificacion_aire(indice_ica) %}
    case
        when {{ indice_ica }} <= 50  then 'Bueno'
        when {{ indice_ica }} <= 100 then 'Moderado'
        else                              'Danino'
    end
{% endmacro %}
