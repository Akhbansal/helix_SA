-- delete before load
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AHRQ_PATIENT_RESOURCE_CHARGE',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_RESOURCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}",
      " DELETE from {{this}} 
        where 
        discharge_date >= (select MIN(DISCHARGE_DATE) AS MIN_DISCH_DT_DEL
        FROM  {{ source('helix_analytics_de_proj_stg', 'STG_CORE_PATIENT_ELEMENT') }}  )
        AND
        discharge_date <= (select LAST_DAY(MAX(DISCHARGE_DATE)) AS MAX_DISCH_DT_DEL 
        FROM  {{ source('helix_analytics_de_proj_stg', 'STG_CORE_PATIENT_ELEMENT') }}  ) ", "{{ set_query_tagging() }}"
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
    PAT_RES_CHRG.ADMIT_DATE	AS	ADMIT_DATE	,
    PAT_RES_CHRG.CDM_CODE	AS	CDM_CODE	,
    PAT_RES_CHRG.DISCHARGE_DATE	AS	DISCHARGE_DATE	,
    PAT_RES_CHRG.FACILITY_ID	AS	FACILITY_ID	,
    PAT_RES_CHRG.I_O_FLAG	AS	IN_OUT_FLAG	,
    PAT_RES_CHRG.MEDICAL_RECORD	AS	MRN	,
    PAT_RES_CHRG.PATIENT_ID	AS	PATIENT_ID	,
    PAT_RES_CHRG.QUANTITY	AS	QUANTITY	,
    PAT_RES_CHRG.RESOURCE_CHARGES	AS	RESOURCE_CHARGES	,
    PAT_RES_CHRG.RESOURCE_COST	AS	RESOURCE_COST	,
    PAT_RES_CHRG.RESOURCE_FIXED_COST 	AS	RESOURCE_FIXED_COST	,
    PAT_RES_CHRG.RESOURCE_VAR_COST	AS	RESOURCE_VAR_COST	,
    PAT_RES_CHRG.SERV_DAY_NUMBER	AS	SERVICE_DAY_NUMBER	,
    PAT_RES_CHRG.SERVICE_DATE	AS	SERVICE_DATE	,
     COALESCE(
            (SELECT MAX(RSOURCE_ID_SK) 
            FROM {{ this }}), 0
        ) + ROW_NUMBER() OVER (ORDER BY PAT_RES_CHRG.PATIENT_ID) AS RSOURCE_ID_SK,
    PAT_RES_CHRG.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_monthly_premier_stg_prem_resource') }} PAT_RES_CHRG

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}