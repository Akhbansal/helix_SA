
--Model to load incremental data from STG_CLARITY_FIN_DEPARTMENT_DIM

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_FIN_DEPARTMENT_DIM',
    unique_key="DEPARTMENT_ID",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_DEPARTMENTDIM'),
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
    to_char(STG_CLARITY_DEPARTMENTDIM.DepartmentEpicID) AS NATIVE_DEPARTMENT_ID,
    STG_CLARITY_DEPARTMENTDIM.IsDepartment AS IS_DEPRTMENT_YN,
    STG_CLARITY_DEPARTMENTDIM.DepartmentKey AS DEPARTMENT_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    STG_CLARITY_DEPARTMENTDIM.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source('helix_analytics_de_proj_stg','STG_CLARITY_DEPARTMENTDIM') }} STG_CLARITY_DEPARTMENTDIM

{% if is_incremental() %}
    WHERE STG_CLARITY_DEPARTMENTDIM.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_FIN_DEPARTMENT_DIM.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        