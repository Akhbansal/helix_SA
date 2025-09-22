
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_STATUS_REFERENCE',
    unique_key=['DISCHARGE_STATUS'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_DISCHARGE_STATUS_REFERNCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}",  "{{ set_query_tagging() }}"
        ],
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
     STATUS_REF.DISCHARGE_STATUS AS DISCHARGE_STATUS,
     STATUS_REF.DISCHARGE_STATUS_DESC AS DISCHARGE_STATUS_DESCRIPTION,
	COALESCE(
           (SELECT MAX(DISCHARGE_STATUS_REFERENCE_ID_SK) 
           FROM {{ source('helix_analytics_de_proj_cdw','DIM_AHRQ_STATUS_REFERENCE')}}), 0
       ) + ROW_NUMBER() OVER (ORDER BY DISCHARGE_STATUS) AS DISCHARGE_STATUS_REFERENCE_ID_SK,
    STATUS_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    STATUS_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_discharge_status_refernce') }} STATUS_REF

{% if is_incremental() %}

    WHERE LAST_MODIFIED_DATE >= (select COALESCE(max(DIM_AHRQ_STATUS_REFERENCE.LAST_MODIFIED_DATE), '1900-01-01') 
      from {{this}}) AND  {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}