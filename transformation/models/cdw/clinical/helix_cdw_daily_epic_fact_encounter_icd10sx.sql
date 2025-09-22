--Model to load incremental data to FACT_ENCOUNTER_ICD10SX
 
--if value of materialized is 'table ' it will be a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}
 
{{ config(
    materialized='incremental',
    alias='FACT_ENCOUNTER_ICD10SX',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        [source('helix_analytics_de_proj_stg', 'STG_CLINICAL_AMBSURG_ICD10SX'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_ERVISITS_ICD10SX'),
        source('helix_analytics_de_proj_stg', 'STG_CLINICAL_INPATIENT_ICD10SX')],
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

with union_query as (
    select  
       null as ICD10_SX_POS ,
        null as ICD10_SX_ID ,
        null as ICD10_SX_CODE ,
        PROCEDURE_DATE ,
        PROVIDER_ID ,
        NATIVE_AMBSURG_ID ,
        null as NATIVE_INPATIENT_ID ,
        null as NATIVE_ER_VISIT_ID ,
        null as NATIVE_ICD10_SX_ID ,
        NATIVE_ANESTHESIA_ID ,  
        NATIVE_TISSUE_ID , 
        NATIVE_PROVIDER_ID ,
        ANESTHESIA_ID ,
        AMBSURG_ICD10SX_ID AS ENCOUNTER_ICD10_SX_ID ,
        AMBSURG_ID AS ENCOUNTER_ID ,
        null as ENCOUNTER_TYPE ,
        DATA_SOURCE_NAME ,
        LAST_MODIFIED_DATE  
    from {{ ref("helix_stg_daily_epic_stg_clarity_ambsurg_icd10sx") }}

    union

    select  
        null as ICD10_SX_POS ,
        null as ICD10_SX_ID ,
        null as ICD10_SX_CODE ,
        PROCEDURE_DATE ,
        PROVIDER_ID ,
        NULL AS NATIVE_AMBSURG_ID ,
        null as NATIVE_INPATIENT_ID ,
        NATIVE_ER_VISIT_ID ,
        null as NATIVE_ICD10_SX_ID ,
        NATIVE_ANESTHESIA_ID ,  
        NATIVE_TISSUE_ID , 
        NATIVE_PROVIDER_ID ,
        ANESTHESIA_ID ,
        ER_VISIT_ICD10_SX_ID AS ENCOUNTER_ICD10_SX_ID ,
        ER_VISIT_ID AS ENCOUNTER_ID ,
        null as ENCOUNTER_TYPE ,
        DATA_SOURCE_NAME ,
        LAST_MODIFIED_DATE 
    from {{ ref("helix_stg_daily_epic_stg_clarity_ervisits_icd10sx") }}

    union

    select  
        null as ICD10_SX_POS ,
        null as ICD10_SX_ID ,
        null as ICD10_SX_CODE ,
        PROCEDURE_DATE ,
        PROVIDER_ID ,
        NULL AS NATIVE_AMBSURG_ID ,
        NATIVE_INPATIENT_ID ,
        null as NATIVE_ER_VISIT_ID ,
        null as NATIVE_ICD10_SX_ID ,
        NATIVE_ANESTHESIA_ID ,  
        NATIVE_TISSUE_ID , 
        NATIVE_PROVIDER_ID ,
        ANESTHESIA_ID ,
        INPATIENT_ICD10_SX_ID AS ENCOUNTER_ICD10_SX_ID ,
        INPATIENT_ID AS ENCOUNTER_ID ,
        null as ENCOUNTER_TYPE ,
        DATA_SOURCE_NAME ,
        LAST_MODIFIED_DATE
    from {{ ref("helix_stg_daily_epic_stg_clarity_inpatients_icd10sx") }}
)

select *,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
         from union_query

	 
{% if is_incremental() %}
    WHERE union_query.LAST_MODIFIED_DATE > (select 
            COALESCE(max(FACT_ENCOUNTER_ICD10SX.LAST_MODIFIED_DATE), '1900-01-01') 
            from {{this}})
    AND {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	         