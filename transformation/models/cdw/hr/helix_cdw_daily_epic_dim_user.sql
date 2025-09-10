
--Model to load incremental data from DIM_USER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_USER',
    unique_key='NATIVE_USER_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_EMP'),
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


        
SELECT 
    COALESCE(
                (SELECT MAX(USER_ID)
                FROM {{ source('helix_analytics_de_proj_cdw','DIM_USER')}}), 0
        ) + ROW_NUMBER() OVER (ORDER BY STG_CLARITY_EMP.USER_ID) AS USER_ID,
    STG_CLARITY_EMP.USER_ID AS NATIVE_USER_ID,
    STG_CLARITY_EMP.NAME AS USER_FULL_NAME,
    IFF(
    DIM_PROVIDER.PROVIDER_ID_SK IS NOT NULL, 
    DIM_PROVIDER.PROVIDER_ID_SK, 
    IFF(
        DIM_PROVIDER.PROVIDER_ID_SK IS NULL AND STG_CLARITY_EMP.PROV_ID IS NULL, 
        -1, 
        0
    )) AS PROVIDER_ID,
    STG_CLARITY_EMP.PROV_ID AS NATIVE_PROVIDER_ID,
    STG_CLARITY_EMP.SYSTEM_LOGIN AS SYSTEM_LOGIN,
    IFF(STG_CLARITY_ZC_USER_STATUS.NAME='INACTIVE','I','A') AS INACTIVE,
    IFF(
    DIM_SECURITY_CLASS.SECURITY_CLASS_ID IS NOT NULL, 
    DIM_SECURITY_CLASS.SECURITY_CLASS_ID, 
    IFF(
        DIM_SECURITY_CLASS.SECURITY_CLASS_ID IS NULL AND STG_CLARITY_EMP.SHARED_SEC_CL_ID IS NULL, 
        -1, 
        0
    )
    ) AS SECURITY_CLASS_ID,
    STG_CLARITY_EMP.SHARED_SEC_CL_ID AS NATIVE_SECURITY_CLASS_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_EMP.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_epic_stg_clarity_emp") }} STG_CLARITY_EMP
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_PROVIDER') }} DIM_PROVIDER 
	ON DIM_PROVIDER.NATIVE_PROVIDER_ID = ('EPIC-'||STG_CLARITY_EMP.PROV_ID)
	LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_zc_user_status') }} STG_CLARITY_ZC_USER_STATUS 
	ON STG_CLARITY_ZC_USER_STATUS.USER_STATUS_C=STG_CLARITY_EMP.USER_STATUS_C
	LEFT JOIN {{ source('helix_analytics_de_proj_cdw','DIM_SECURITY_CLASS') }} DIM_SECURITY_CLASS
	ON DIM_SECURITY_CLASS.NATIVE_SECURITY_CLASS_ID = STG_CLARITY_EMP.SHARED_SEC_CL_ID
	

{% if is_incremental() %}
    WHERE STG_CLARITY_EMP.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_USER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        