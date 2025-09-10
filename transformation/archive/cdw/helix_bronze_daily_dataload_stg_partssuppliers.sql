--Model to load incremental data from raw_part to stg_part as part of bronze layer

 --if value of materialized is 'table ' it will be  a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}  
{{ log("Target table name..... :"~this, info=True) }}  
 

{{
    config(
        alias='STG_PARTSSUPPLIER',
        unique_key=["PS_PART_CODE","PS_SUPP_CODE"],
        materialized=var('type_of_load'), 
        pre_hook=["{{ get_materialization() }}",
            "{{update_pre_data_load_task_run_stats(source('helix_poc_proj', 'RAW_PARTSSUPPLIER'),this,var('batch_name'),model.original_file_path,var('where_clause_source_col_name') ) }}"],
        post_hook=[
               "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
               "{{update_post_data_load_task_run_stats( this,var('batch_name'),model.original_file_path ,'COMPLETED','NA',var('where_clause_source_col_name'))
                }}"
               ]
    )
}}

with previous_metadata_timestamp as (
    {{ get_max_modified_timestamp(model.original_file_path) }}
)

  SELECT *, '' as P_MFGR,  
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
  FROM 
     {{ source('helix_poc_proj', 'RAW_PARTSSUPPLIER') }}

{% if is_incremental() %}
    -- this filter will only be applied on an incremental run
    WHERE PS_MODIFIED_DATE > (select TARGET_LAST_LOADED_TIME from previous_metadata_timestamp) -- column in task_metadata table , checking for the last loaded date
        AND EXISTS       (
                    select status from {{source('helix_poc_audit_proj', 'TASK_RUN_STATS')}} A WHERE A.execution_run_id in 
                    (    with batch_dtls_cte AS (
                    SELECT distinct batch_id as batch_id from 
                    {{ source('helix_poc_audit_proj', 'BATCH_METADATA') }}
                    where batch_name = {{'batch_name'}}
                    ),
                    job_dtls_cte AS (
                        SELECT distinct job_id, job_name as job_name from 
                        {{ source('helix_poc_audit_proj', 'JOB_METADATA') }} job_meta_tbl, batch_dtls_cte cte
                            where job_meta_tbl.batch_id = cte.batch_id
                            and lower(job_name) = {{'job_name'}}
                    ),
                    batch_run_dtls_cte AS (
                        SELECT distinct execution_run_id as execution_run_id from 
                    {{ source('helix_poc_audit_proj', 'BATCH_RUN_STATS') }} batch_stats_tbl, batch_dtls_cte cte
                            where batch_stats_tbl.batch_id = cte.batch_id 
                            and status='RUNNING' -- and running state
                    )
                        select t1.execution_run_id from batch_run_dtls_cte t1,job_dtls_cte t2
                    ) AND A.STATUS='RUNNING'
        )
{% endif %}