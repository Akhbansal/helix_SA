
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AHRQ_PATIENT_READMISSION',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_READMIT'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}",
      " DELETE from {{this}} 
        where 
        INITIAL_DISCHARGE_DATE >= add_months(date_trunc('month',current_date),-18)
                AND
        INITIAL_DISCHARGE_DATE <= last_day(current_date) ","{{ set_query_tagging() }}"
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
    prem_readmit.FACILITY_ID	AS	FACILITY_ID	,
    prem_readmit.MEDICAL_RECORD	AS	MRN	,
    prem_readmit.INIT_ADMIT_DATE	AS	INITIAL_ADMIT_DATE	,
    prem_readmit.INIT_DISCHARGE_DATE	AS	INITIAL_DISCHARGE_DATE	,
    prem_readmit.INIT_I_O_FLAG	AS	INITIAL_INPUT_OUTPUT_FLAG	,
    prem_readmit.INIT_PATIENT_ID	AS	INITIAL_PATIENT_ID	,
    prem_readmit.READMIT_PATIENT_ID	AS	READMIT_PATIENT_ID	,
    prem_readmit.READMIT_DISCHARGE_DATE	AS	READMIT_DISCHARGE_DATE	,
    prem_readmit.READMIT_I_O_FLAG	AS	READMIT_I_O_FLAG	,
    prem_readmit.READMIT_ADMIT_DATE	AS	READMIT_ADMIT_DATE	,
    prem_readmit.DAYS_BETWEEN_VISITS	AS	DAYS_BETWEEN_VISITS	,
    COALESCE(
                (SELECT MAX(READMIT_ID_SK)
                FROM HELIX_DB_CDW_DEV.CDW_CLINICAL.FACT_AHRQ_PATIENT_READMISSION), 1
        ) + ROW_NUMBER() OVER (ORDER BY INITIAL_DISCHARGE_DATE, READMIT_DISCHARGE_DATE,FACILITY_ID, MRN,INITIAL_PATIENT_ID, READMIT_PATIENT_ID ) AS READMIT_ID_SK,
 ---(SELECT CASE WHEN MAX(READMIT_ID_SK) IS NULL THEN 1 ELSE MAX(READMIT_ID_SK)+1 END AS READMIT_ID_SK FROM {{this}}) AS READMIT_ID_SK,
prem_readmit.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
prem_readmit.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATEMODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_monthly_premier_stg_prem_readmit') }} prem_readmit

{% if is_incremental() %}
    -- WHERE   STG_CORE_PATIENT_ELEMENT.MODIFIED_DATE > (select COALESCE(max(MODIFIED_DATE), '1900-01-01') from {{this}})  -- This may not be req , pl CHECK
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
    -- AND STG_FAC_DEMOG.CHECKSUM_HASH_KEY 
{% endif %}