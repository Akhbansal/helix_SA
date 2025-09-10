
--Model to load incremental data from STG_MERGEMRN

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_MERGEMRN',
    unique_key=['MERGEMRNID'],

     pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_IDENTITY_ID_HX'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}",
    "TRUNCATE TABLE {{ this }}"],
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
            (SELECT MAX(STG_MERGEMRN.MERGEMRNID)
            FROM {{ source('helix_analytics_de_proj_stg','STG_MERGEMRN')}}), 0
    ) + ROW_NUMBER() OVER (ORDER BY STG_IDENTITY_ID_HX.PAT_ID,STG_IDENTITY_ID_HX.LINE) AS MERGEMRNID,
      STG_IDENTITY_ID_HX.ID_HX AS OLDMRN,
    STG_IDENTITY_ID_HX.OLD_PAT_ID AS OLDNATIVEPATIENTID,
    DIM_PATIENT.PATIENT_ID_SK AS OLDPATIENTID,
    STG_IDENTITY_ID_HX.IDENTITY_NEW_ID AS NEWMRN,
    STG_IDENTITY_ID_HX.PAT_ID AS NEWNATIVEPATIENTID,
    DIM_PATIENT.PATIENT_ID_SK AS NEWPATIENTID,
    STG_IDENTITY_ID_HX.ID_CHG_DATE AS ALTEREDDATE,
    STG_IDENTITY_ID_HX.ID_CHG_DATE AS EXTRACTDATE,
	NULL AS OPERATION_TYPE,
    NULL AS OPERATION_TIMESTAMP,
    STG_IDENTITY_ID_HX.LAST_MODIFIED_DATE as LAST_MODIFIED_DATE,
    FIRST_VALUE(DIM_PATIENT.PATIENT_ID_SK) OVER (
        PARTITION BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID,STG_IDENTITY_ID_HX.PAT_ID
        ORDER BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID asc,STG_IDENTITY_ID_HX.PAT_ID asc, STG_IDENTITY_ID_HX.ID_CHG_DATE  desc
    ) AS  MERGEDTOPATIENTID,
    FIRST_VALUE(STG_IDENTITY_ID_HX.IDENTITY_NEW_ID)  OVER (
        PARTITION BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID,STG_IDENTITY_ID_HX.PAT_ID
        ORDER BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID asc,STG_IDENTITY_ID_HX.PAT_ID asc, STG_IDENTITY_ID_HX.ID_CHG_DATE  desc
    ) AS MERGEDTOMRN,
    FIRST_VALUE(STG_IDENTITY_ID_HX.PAT_ID) OVER (
        PARTITION BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID,STG_IDENTITY_ID_HX.PAT_ID
        ORDER BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID asc,STG_IDENTITY_ID_HX.PAT_ID asc, STG_IDENTITY_ID_HX.ID_CHG_DATE  desc
    ) AS MERGEDTONATIVEPATIENTID,
    FIRST_VALUE(STG_IDENTITY_ID_HX.PAT_ID) OVER (
        PARTITION BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID,STG_IDENTITY_ID_HX.PAT_ID
        ORDER BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID asc,STG_IDENTITY_ID_HX.PAT_ID asc, STG_IDENTITY_ID_HX.ID_CHG_DATE  desc
    ) AS LATEST_NATIVE_PAT_ID,
    FIRST_VALUE(STG_IDENTITY_ID_HX.IDENTITY_NEW_ID) OVER (
        PARTITION BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID,STG_IDENTITY_ID_HX.PAT_ID
        ORDER BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID asc,STG_IDENTITY_ID_HX.PAT_ID asc, STG_IDENTITY_ID_HX.ID_CHG_DATE  desc
    ) AS LATEST_MRN,
     FIRST_VALUE(DIM_PATIENT.PATIENT_ID_SK) OVER (
        PARTITION BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID,STG_IDENTITY_ID_HX.PAT_ID
        ORDER BY STG_IDENTITY_ID_HX.IDENTITY_NEW_ID asc,STG_IDENTITY_ID_HX.PAT_ID asc, STG_IDENTITY_ID_HX.ID_CHG_DATE  desc
    ) AS  LATEST_PATIENT_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_identity_id_hx') }} STG_IDENTITY_ID_HX
    LEFT JOIN  {{ source("helix_analytics_de_proj_cdw", "DIM_PATIENT") }} DIM_PATIENT
	ON DIM_PATIENT.NATIVE_PATIENT_ID = STG_IDENTITY_ID_HX.OLD_PAT_ID	
WHERE  STG_IDENTITY_ID_HX.ID_TYPE_HX=14 AND STG_IDENTITY_ID_HX.ID_CHG_TYPE_C in (2,4) 
AND 
{% if is_incremental() %}
      {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}