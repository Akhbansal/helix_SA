{% macro raise_exc(arg1) %}
{% if arg1 == 1  %}
  {{ exceptions.raise_compiler_error("DELIBERATELY FAILING FROM DBT " ~ arg1) }}
{% endif %}
{% endmacro %}