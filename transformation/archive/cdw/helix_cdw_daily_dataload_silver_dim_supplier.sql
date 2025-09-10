--if value of materialized is 'table ' it will be  a full load else it is 'incremental'
{{ log("Task Name..... :"~model.original_file_path, info=True) }}  
{{ log("Target table name..... :"~this, info=True) }} 

{% set table_ref = ref('helix_bronze_daily_dataload_stg_suppliers') %}
{% set full_table_name = adapter.get_relation(
    database=table_ref.database,
    schema=table_ref.schema,
    identifier=table_ref.identifier
) %}
{% set unquoted_full_table_name = full_table_name| replace('\"','') %}
{{ log("Source table name..... :" ~unquoted_full_table_name, info=True) }}

{{
    config(  
        materialized='incremental',
        alias='DIM_SUPPLIER',
        unique_key='S_SUPP_CODE',
        pre_hook=["{{ get_materialization() }}",
            "{{update_pre_data_load_task_run_stats(
        adapter.get_relation(
        database=ref('helix_bronze_daily_dataload_stg_suppliers').database,
        schema=ref('helix_bronze_daily_dataload_stg_suppliers').schema,
        identifier=ref('helix_bronze_daily_dataload_stg_suppliers').identifier)| replace('\"',''),
        this,
        var('batch_name'),
        model.original_file_path,
        var('stg_supp_filter_col_nm') )
        }}"],
        post_hook=[
               "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
               "{{update_post_data_load_task_run_stats( this,
               var('batch_name'),
               model.original_file_path ,
               'COMPLETED',
               'NA',
               var('stg_supp_filter_col_nm'))
                }}"
        ]
    )
}}

SELECT seq_stg_part.nextval as S_SUPPKEY, 
        S_SUPP_CODE, S_SUPP_NAME as S_NAME, S_ADDRESS, B.N_NATIONKEY as S_NATIONKEY, S_PHONE, S_ACCTBAL, S_COMMENT, S_MODIFIED_DATE,  
       {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM 
    {{ ref('helix_bronze_daily_dataload_stg_suppliers') }} A
    
     
    LEFT JOIN DA_HELIX_DB_TEST.HELIX_CDW.DIM_NATION B
    ON A.S_NATION_NAME = B.N_NAME

{% if is_incremental() %}

  WHERE S_modified_date > (select COALESCE(max(S_MODIFIED_DATE), '1900-01-01') from {{this}}) -- column in task_metadata table , checking for the last loaded date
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