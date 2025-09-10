{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AHRQ_PATIENT_ENCOUNTER_CPT',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_AHRQ_PATIENT_SAFETY_INDICATOR'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}",
      "   DELETE from {{this}} 
        where 
        discharge_date >= (select MIN(DISCHARGE_DATE) AS MIN_DISCH_DT_DEL
        FROM  {{ source('helix_analytics_de_proj_stg', 'STG_CORE_PATIENT_ELEMENT') }}  )
        AND
        discharge_date <= (select LAST_DAY(MAX(DISCHARGE_DATE)) AS MAX_DISCH_DT_DEL 
        FROM  {{ source('helix_analytics_de_proj_stg', 'STG_CORE_PATIENT_ELEMENT') }}  ) ","{{ set_query_tagging() }}"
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
    cpt.PROVIDER_NUMBER	AS	PROVIDER_NUMBER	,
    cpt.PATIENT_ID	AS	PATIENT_ID	,
    cpt.DISCHARGE_DATE	AS	DISCHARGE_DATE	,
    cpt.I_O_FLAG	AS	IN_OUT_FLAG	,
null	AS	MEDICAL_RECORD	,
    cpt.MEDICAL_RECORD	AS MRN,
    cpt.ADMIT_DATE	AS	ADMIT_DATE	,
    cpt.CPT4_CODE	AS	CPT_CODE	,
    cpt.CPT4_POS	AS	CPT_POS	,
 COALESCE(
            (SELECT MAX(FACT_AHRQ_PATIENT_ENCOUNTER_CPT.CUR_PROCEDUREL_TERMINOLOGY_CPT_ID_SK)
            FROM {{ source('helix_analytics_de_proj_cdw','FACT_AHRQ_PATIENT_ENCOUNTER_CPT')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY PATIENT_ID,ADMIT_DATE) AS CUR_PROCEDUREL_TERMINOLOGY_CPT_ID_SK,   
CPT.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
sysdate() AS LAST_MODIFIED_DATE,

    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_monthly_premier_stg_prem_curnt_procdrl_trmnlgy_cpt') }} cpt

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}