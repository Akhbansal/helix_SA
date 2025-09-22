--Model to load incremental data from DIM_AHRQ_PAYOR_REFERENCE	


--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_PAYOR_REFERENCE',
     unique_key=["FACILITY_PAYOR_CODE","FACILITY_ID"],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_FACILITY_PAYER_REFERENCE'),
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
           (SELECT MAX(FACILITY_PAYER_REFERENCE_ID_SK) 
           FROM {{ source('helix_analytics_de_proj_cdw','DIM_AHRQ_PAYOR_REFERENCE')}}), 0
       ) + ROW_NUMBER() OVER (ORDER BY FACILITY_PAYOR_CODE,FACILITY_ID) AS FACILITY_PAYER_REFERENCE_ID_SK,
STG_PFPR.FACILITY_ID,
STG_PFPR.FACILITY_PAYOR_CODE,
STG_PFPR.FACILITY_PAYOR_DESC AS FACILITY_PAYOR_DESCRIPTION,
STG_PFPR.STD_PAYER_CODE,
STG_PFPR.STD_PAYER_DESC AS STD_PAYER_DESCRIPTION,
STG_PFPR.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_daily_premier_stg_prem_facility_payer_reference') }} STG_PFPR
    
{% if is_incremental() %}
    WHERE STG_PFPR.LAST_MODIFIED_DATE >= (select COALESCE(max(DIM_AHRQ_PAYOR_REFERENCE.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        