-- delete before load
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_ZIP_CODE_REFERENCE',
    unique_key=['PATIENT_ZIP_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_PAT_ZIP_CODE_REF'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}", "{{ set_query_tagging() }}"
        ],
    post_hook=[
    "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
    "{{update_post_data_load_task_run_stats(
        this,
        var('batch_name'),
        model.original_file_path,
        'COMPLETED',
        'NA',
        ''
    )}}"
    ]
)}}

SELECT
COALESCE(ZIP_CD_REF.PATIENT_ZIP_CODE,'') AS PATIENT_ZIP_CODE,
ZIP_CD_REF.MAJOR_CITY_STATE AS MAJOR_CITY_STATE,
ZIP_CD_REF.MAJOR_CITY AS MAJOR_CITY,
ZIP_CD_REF.CNTY_FIPS_STATE AS CNTY_FIPS_STATE,
ZIP_CD_REF.CNTY_FIPS AS CNTY_FIPS,
ZIP_CD_REF.COUNTY_NAME AS COUNTY_NAME,
ZIP_CD_REF.STATE AS STATE,
ZIP_CD_REF.STATE_DESC AS STATE_DESCRIPTION,
ZIP_CD_REF.REGION_DESC AS REGION_DESCRIPTION,
ZIP_CD_REF.AREA_DESC AS AREA_DESCRIPTION,
COALESCE(
    CAST((SELECT MAX(PATIENT_ZIP_CODE_REFERENCE_ID_SK)
          FROM {{ source('helix_analytics_de_proj_cdw','DIM_AHRQ_ZIP_CODE_REFERENCE')}}) AS NUMBER),
    0) + ROW_NUMBER() OVER (ORDER BY ZIP_CD_REF.PATIENT_ZIP_CODE) AS PATIENT_ZIP_CODE_REFERENCE_ID_SK,
ZIP_CD_REF.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
ZIP_CD_REF.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ ref('helix_stg_monthly_premier_stg_prem_pat_zip_code_ref') }} ZIP_CD_REF

{% if is_incremental() %}
    WHERE ZIP_CD_REF.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    and {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}