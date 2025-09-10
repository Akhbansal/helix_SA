-- tRUNCATE rELOAD
{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_AHRQ_CHARGE_CODE_REFERENCE',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PREM_FACILITY_CHARGE_CODES_REF_SPL'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}", "truncate table  IF EXISTS {{this}} ", "{{ set_query_tagging() }}"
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
    charge_cd_ref_spl.FACILITY_ID as FACILITY_ID,
    charge_cd_ref_spl.CDM_CODE as CDM_CODE,
    charge_cd_ref_spl.CDM_DESCRIPTION as CDM_DESCRIPTION,
    charge_cd_ref_spl.CDM_START_DATE as CDM_START_DATE,
    charge_cd_ref_spl.CDM_END_DATE as CDM_END_DATE,
    charge_cd_ref_spl.PCD_PROCEDURE_DESC_V10 as PCD_PROCEDURE_DESCRIPTION_V10,
    charge_cd_ref_spl.SPL_UNIT_CONV as SPL_UNIT_CONV,
    charge_cd_ref_spl.CPM_DESCRIPTION as CPM_DESCRIPTION,
    charge_cd_ref_spl.CPM_UNIT as CPM_UNIT,
    charge_cd_ref_spl.PCS_DESCRIPTION as PCS_DESCRIPTION,
    charge_cd_ref_spl.PCD_DEPARTMENT_DESC_V10 as PCD_DEPARTMENT_DESCRIPTION_V10,
    charge_cd_ref_spl.PCD_DEPT_V10_ROLLUP_CAT_DESC as PCD_DEPARTMENT_V10_ROLLUP_CAT_DESCRIPTION,
    charge_cd_ref_spl.PCD_SPL_MOD_CODE as PCD_SPL_MOD_CODE,
    charge_cd_ref_spl.PCD_SPL_MOD_DESC as PCD_SPL_MOD_DESCRIPTION,
    COALESCE(
                (SELECT MAX(FACILITY_CHARGE_CODES_REF_SPL_ID_SK) 
                FROM {{ this }}), 0
            ) + ROW_NUMBER() OVER (ORDER BY FACILITY_ID) AS FACILITY_CHARGE_CODES_REF_SPL_ID_SK,
    charge_cd_ref_spl.DATA_SOURCE_NAME AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
   {{ ref('helix_stg_monthly_premier_stg_prem_facility_charge_codes_ref_spl') }} charge_cd_ref_spl

{% if is_incremental() %}

    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}

{% endif %}