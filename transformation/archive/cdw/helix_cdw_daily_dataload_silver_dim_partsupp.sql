--if value of materialized is 'table ' it will be  a full load else it is 'incremental'
{{ log("Task Name..... :"~model.original_file_path, info=True) }}  
{{ log("Target table name..... :"~this, info=True) }} 



{{
    config( 
        materialized='incremental',
        alias='DIM_PARTSUPP',
        unique_key=['PS_PARTKEY','PS_SUPPKEY'],
        pre_hook=["{{ get_materialization() }}",
            "{{update_pre_data_load_task_run_stats(
        adapter.get_relation(
        database=ref('helix_bronze_daily_dataload_stg_partssuppliers').database,
        schema=ref('helix_bronze_daily_dataload_stg_partssuppliers').schema,
        identifier=ref('helix_bronze_daily_dataload_stg_partssuppliers').identifier)| replace('\"',''),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name') )
        }}"],
        post_hook=[
               "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
               "{{update_post_data_load_task_run_stats( this,
               var('batch_name'),
               model.original_file_path ,
               'COMPLETED',
               'NA',
               var('where_clause_source_col_name'))
                }}"
        ]
    )
}}



SELECT B.P_PARTKEY as PS_PARTKEY, C.S_SUPPKEY as PS_SUPPKEY, PS_AVAILQTY, PS_SUPPLYCOST, PS_COMMENT, PS_MODIFIED_DATE,  
       {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM 
    {{ ref('helix_bronze_daily_dataload_stg_partssuppliers') }} A
   
    LEFT JOIN {{ ref('helix_cdw_daily_dataload_silver_dim_parts') }} B ON A.PS_PART_CODE = B.P_PART_CODE
    LEFT JOIN {{ ref('helix_cdw_daily_dataload_silver_dim_supplier') }} C ON A.PS_SUPP_CODE = C.S_SUPP_CODE


{% if is_incremental() %}

  WHERE PS_MODIFIED_DATE > (select COALESCE(max(PS_MODIFIED_DATE), '1900-01-01') from {{this}})
  --(select TARGET_LAST_LOADED_TIME from previous_metadata_timestamp) -- column in task_metadata table , checking for the last loaded date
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