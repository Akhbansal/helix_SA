-- TRunc & Reload
--Model to load incremental data from 

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_FACILITY_CHARGE_CODES_REF_SPL',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_FACILITY_CHARGE_CODES_REFERENCE_SPL'),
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
    charge_cd_ref_spl.FACILITY_ID as FACILITY_ID,
    charge_cd_ref_spl.CDM_CODE as CDM_CODE,
    charge_cd_ref_spl.CDM_DESC as CDM_DESCRIPTION,
    charge_cd_ref_spl.CDM_START_DATE as CDM_START_DATE,
    charge_cd_ref_spl.CDM_END_DATE as CDM_END_DATE,
    charge_cd_ref_spl.PCD_PROCEDURE_DESC_V10 as PCD_PROCEDURE_DESC_V10,
    charge_cd_ref_spl.SPL_UNIT_CONV as SPL_UNIT_CONV,
    charge_cd_ref_spl.CPM_DESC as CPM_DESCRIPTION,
    charge_cd_ref_spl.CPM_UNIT as CPM_UNIT,
    charge_cd_ref_spl.PCS_DESC as PCS_DESCRIPTION,
    charge_cd_ref_spl.PCD_DEPT_DESC_V10 as PCD_DEPARTMENT_DESC_V10,
    charge_cd_ref_spl.PCD_DEPT_V10_ROLLUP_CAT_DESC as PCD_DEPT_V10_ROLLUP_CAT_DESC,
    charge_cd_ref_spl.PCD_SPL_MOD_CODE as PCD_SPL_MOD_CODE,
    charge_cd_ref_spl.PCD_SPL_MOD_DESC as PCD_SPL_MOD_DESC,
    'PREMIER' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_FACILITY_CHARGE_CODES_REFERENCE_SPL") }} charge_cd_ref_spl

{% if is_incremental() %}
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
