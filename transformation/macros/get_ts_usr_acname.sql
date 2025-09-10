{% macro get_ts_usr_acname(batch_name,job_name) %}

--populating batch id details
{% set batch_id_query %}
    SELECT distinct batch_id as batch_id from 
        {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
        --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_METADATA
            where batch_name = '{{ batch_name }}'
{% endset %}

{% if execute %}
    {% set batch_id_result = run_query(batch_id_query) %}
    {% set batch_id = batch_id_result.columns[0].values()[0] %}
{% else %}
    {% set batch_id = '' %}
{% endif %}


--populating job details
{% set job_id_query %}
    with batch_dtls_cte AS (
        SELECT distinct batch_id as batch_id from 
        {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
        --DA_HELIX_DB_TEST.HELIX_AUDIT.BATCH_METADATA
            where batch_name = '{{ batch_name }}'
    )
    SELECT distinct job_id, job_name as job_name,job_run_id,execution_run_id from 
            {{ source('helix_analytics_de_proj_audit', 'JOB_RUN_STATS') }} job_run_stats_tbl, batch_dtls_cte cte
            --DA_HELIX_DB_TEST.HELIX_AUDIT.JOB_METADATA
                --where job_meta_tbl.batch_id = cte.batch_id
                where lower(job_name) = '{{ job_name }}'
                and status='RUNNING'
{% endset %}

{% if execute %}
    {% set job_id_result = run_query(job_id_query) %}
    {% set job_id = job_id_result.columns[0].values()[0] %}
    {% set job_run_id = job_id_result.columns[2].values()[0] %}
    {% set execution_run_id = job_id_result.columns[3].values()[0] %}
{% else %}
    {% set job_id = '' %}
    {% set job_run_id = '' %}
    {% set execution_run_id = '' %}
{% endif %} 
    {{ batch_id }} as  BATCH_ID,
	{{ job_id }} as JOB_ID,
	'{{ execution_run_id }}' as EXECUTION_ID,
	{{ job_run_id }}  as INSTANCE_ID,
    CURRENT_USER() as CREATED_BY,
    CURRENT_TIMESTAMP() as CREATED_TIMESTAMP,  
    CURRENT_USER() as MODIFIED_BY,
    CURRENT_TIMESTAMP() as MODIFIED_TIMESTAMP
{% endmacro %}