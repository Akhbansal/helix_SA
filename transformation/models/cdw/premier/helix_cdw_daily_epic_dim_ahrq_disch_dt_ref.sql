--Model to load incremental data from DIM_AHRQ_DISCH_DT_REF	


--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_DISCH_DT_REF',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_DISCHARGE_DATE_REFERENCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}"],
    post_hook=[
    "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
    "{{update_post_data_load_task_run_stats(
        this,
        var('batch_name'),
        model.original_file_path,
        'COMPLETED',
        'NA',
        var('where_clause_source_col_name')
    )}}"
    ]
)}}

    
SELECT 
COALESCE(
                (SELECT MAX(discharge_dt_REF_ID_SK)
                FROM {{ source('helix_analytics_de_proj_cdw','DIM_AHRQ_DISCH_DT_REF')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_PDDR.checksum_hash_key) AS discharge_dt_REF_ID_SK,
STG_PDDR.checksum_hash_key,
STG_PDDR.discharge_date,
STG_PDDR.discharge_month,
STG_PDDR.discharge_month_name,
STG_PDDR.discharge_quarter,
STG_PDDR.discharge_qtr_desc,
STG_PDDR.discharge_year,
STG_PDDR.discharge_day_of_week,
STG_PDDR.discharged_on_holiday,
STG_PDDR.discharge_weekday,
STG_PDDR.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_daily_premier_stg_prem_discharge_date_reference') }} STG_PDDR
    
{% if is_incremental() %}
    WHERE STG_PDDR.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        