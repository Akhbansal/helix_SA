{% macro get_materialization() %}
    {% if execute %}
        {% set materialization %}
            {{ log("Task Name..... :" ~ model.original_file_path, info=True) }}  
            {{ log("Target table name..... :" ~ this, info=True) }}
            SELECT DISTINCT TYPE_OF_LOAD
            FROM {{ source('helix_analytics_de_proj_audit', 'TASK_METADATA') }}
            WHERE TASK_NAME = '{{ model.original_file_path }}'
        {% endset %}
        
        {% set results = run_query(materialization) %}
        
        {% if results and results.columns[0].values() %}
            {% set mat_type = results.columns[0].values()[0] %}
            {{ log('Materialization type from query: ' ~ mat_type, info=True) }}
            
            {% if mat_type.lower() == 'full-refresh' %}
                TRUNCATE TABLE {{ this }};
                {{ log('Full refresh identified: Table truncated', info=True) }}
            {% else %}
                {{ log('Starting incremental load', info=True) }}
            {% endif %}
        {% else %}
             {{ log('No Materialisation Type available.......', info=True) }}
        {% endif %}
    {% endif %}
{% endmacro %}