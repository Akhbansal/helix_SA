
--Model to load incremental data from STG_D_PROV_PRIMARY_HIERARCHY

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_D_PROV_PRIMARY_HIERARCHY',
    unique_key='PROV_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_D_PROV_PRIMARY_HIERARCHY'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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
    RAW_D_PROV_PRIMARY_HIERARCHY.PROV_ID AS PROV_ID,
    RAW_D_PROV_PRIMARY_HIERARCHY.PROV_NAME AS PROV_NAME,
    RAW_D_PROV_PRIMARY_HIERARCHY.PROV_NM_WID AS PROV_NM_WID,
    RAW_D_PROV_PRIMARY_HIERARCHY.PROV_NM_CRED AS PROV_NM_CRED,
    RAW_D_PROV_PRIMARY_HIERARCHY.PROV_NM_CRED_WID AS PROV_NM_CRED_WID,
    RAW_D_PROV_PRIMARY_HIERARCHY.DEPARTMENT_ID AS DEPARTMENT_ID,
    RAW_D_PROV_PRIMARY_HIERARCHY.DEPARTMENT_NAME AS DEPARTMENT_NAME,
    RAW_D_PROV_PRIMARY_HIERARCHY.DEPARTMENT_NM_WID AS DEPARTMENT_NM_WID,
    RAW_D_PROV_PRIMARY_HIERARCHY.LOC_ID AS LOC_ID,
    RAW_D_PROV_PRIMARY_HIERARCHY.LOC_NAME AS LOC_NAME,
    RAW_D_PROV_PRIMARY_HIERARCHY.LOC_NM_WID AS LOC_NM_WID,
    RAW_D_PROV_PRIMARY_HIERARCHY.SERV_AREA_ID AS SERV_AREA_ID,
    RAW_D_PROV_PRIMARY_HIERARCHY.SERV_AREA_NAME AS SERV_AREA_NAME,
    RAW_D_PROV_PRIMARY_HIERARCHY.SERV_AREA_NM_WID AS SERV_AREA_NM_WID,
    RAW_D_PROV_PRIMARY_HIERARCHY.CREDENTIALS AS CREDENTIALS,
    RAW_D_PROV_PRIMARY_HIERARCHY.NPI AS NPI,
    RAW_D_PROV_PRIMARY_HIERARCHY.EPICCARE_PROV_YN AS EPICCARE_PROV_YN,
    RAW_D_PROV_PRIMARY_HIERARCHY.SPECIALTY_C AS SPECIALTY_C,
    RAW_D_PROV_PRIMARY_HIERARCHY.SPECIALTY_NAME AS SPECIALTY_NAME,
    RAW_D_PROV_PRIMARY_HIERARCHY.INTERNAL_ADDRESS_YN AS INTERNAL_ADDRESS_YN,
    RAW_D_PROV_PRIMARY_HIERARCHY.EXTERNAL_NAME AS EXTERNAL_NAME,
    RAW_D_PROV_PRIMARY_HIERARCHY.ACTIVE_STATUS_C AS ACTIVE_STATUS_C,
    RAW_D_PROV_PRIMARY_HIERARCHY.ACTIVE_STATUS AS ACTIVE_STATUS,
    RAW_D_PROV_PRIMARY_HIERARCHY.PROVIDER_TYPE_C AS PROVIDER_TYPE_C,
    RAW_D_PROV_PRIMARY_HIERARCHY.PROVIDER_TYPE AS PROVIDER_TYPE,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_D_PROV_PRIMARY_HIERARCHY") }} RAW_D_PROV_PRIMARY_HIERARCHY
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_D_PROV_PRIMARY_HIERARCHY.PROV_ID) = lower(C.PROV_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        