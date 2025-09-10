-- TRunc & Reload
--Model to load incremental data from 

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_PAT_ZIP_CODE_REF',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_PATIENT_ZIP_CDE_REFERENCE'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","truncate table  IF EXISTS {{this}} ","{{ set_query_tagging() }}"],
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
ZIP_CD_REF.PATIENT_ZIP_CODE AS PATIENT_ZIP_CODE,
ZIP_CD_REF.MAJOR_CITY_STATE AS MAJOR_CITY_STATE,
ZIP_CD_REF.MAJOR_CITY AS MAJOR_CITY,
ZIP_CD_REF.CNTY_FIPS_STATE AS CNTY_FIPS_STATE,
ZIP_CD_REF.CNTY_FIPS AS CNTY_FIPS,
ZIP_CD_REF.COUNTY_NAME AS COUNTY_NAME,
ZIP_CD_REF.STATE AS STATE,
ZIP_CD_REF.STATE_DESC AS STATE_DESC,
ZIP_CD_REF.REGION_DESC AS REGION_DESC,
ZIP_CD_REF.AREA_DESC AS AREA_DESC,
{{ dbt_utils.generate_surrogate_key(['MAJOR_CITY_STATE','MAJOR_CITY','CNTY_FIPS_STATE','CNTY_FIPS','COUNTY_NAME','STATE','STATE_DESC','REGION_DESC','AREA_DESC']) }} 
                          AS CHECKSUM_HASH_KEY,

    'PREMIER' AS DATA_SOURCE_NAME,
    ZIP_CD_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_PATIENT_ZIP_CDE_REFERENCE") }} ZIP_CD_REF
    

{% if is_incremental() %}
    -- WHERE AHRQ_PATIENT_SAFETY_INDICATOR90.LAST_MODIFIED_DATE > (select COALESCE(max(AHRQ_PATIENT_SAFETY_INDICATORS90.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        