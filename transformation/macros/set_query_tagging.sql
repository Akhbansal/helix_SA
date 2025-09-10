
{% macro set_query_tagging() %}

    {%- set model_path = model['path'].split('/') -%}
    {%- set model_name = model['name'] -%}
    {%- set parts = model_name.split('_') -%}

    {%- if 'staging' in model_path %}
        {%- set layer = parts[1] -%}
        {%- set source_system = model_path[model_path.index('staging') + 1] -%}
        {%- if source_system in parts %}
            {%- set ss_idx = parts.index(source_system) -%}
            {%- set table_name = parts[ss_idx + 1:] | join('_') -%}
        {%- else %}
            {%- set stg_indices = [] -%}
            {%- for i in range(parts | length) %}
                {%- if parts[i] == 'stg' %}
                    {%- do stg_indices.append(i) %}
                {%- endif %}
            {%- endfor %}
            {%- set last_stg_idx = stg_indices[-1] if stg_indices else None -%}
            {%- set table_name = parts[(last_stg_idx + 1):] | join('_') if last_stg_idx is not none else model_name -%}
        {%- endif %}
        {%- set query_tag = 'TRANS_' ~ layer ~ '_' ~ source_system ~ '_' ~ table_name -%}

    {%- elif 'cdw' in model_path %}
        {%- set layer = parts[1] -%}
        {%- set domain = model_path[model_path.index('cdw') + 1] -%}
        {%- if 'epic' in parts -%}
            {%- set key_idx = parts.index('epic') -%}
        {%- elif 'premier' in parts -%}
            {%- set key_idx = parts.index('premier') -%}
        {%- else -%}
            {%- set key_idx = None -%}
        {%- endif -%}
        {%- if key_idx is not none -%}
            {%- set table_name = parts[key_idx + 1:] | join('_') -%}
            {%- set query_tag = 'TRANS_' ~ layer ~ '_' ~ domain ~ '_' ~ table_name -%}
        {%- else -%}
            {%- set query_tag = 'TRANS_UNKNOWN' -%}
        {%- endif %}
    {%- else %}
        {%- set query_tag = 'TRANS_UNKNOWN' -%}
    {%- endif %}

    {{ log("Query tag being set: " ~ query_tag, info=True) }}

    ALTER SESSION SET QUERY_TAG = '{{ query_tag }}';

{% endmacro %}
