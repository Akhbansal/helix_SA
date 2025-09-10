--if value of materialized is 'table ' it will be  a full load else it is 'incremental'
{{ log("Task Name..... :"~model.original_file_path, info=True) }}  
{{ log("Target table name..... :"~this, info=True) }} 

{% set table_ref = ref('helix_bronze_daily_dataload_stg_customers') %}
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
        alias='DIM_CUSTOMER',
        unique_key='C_CODE',
        pre_hook=["{{ get_materialization() }}",
            "{{update_pre_data_load_task_run_stats(
        adapter.get_relation(
        database=ref('helix_bronze_daily_dataload_stg_customers').database,
        schema=ref('helix_bronze_daily_dataload_stg_customers').schema,
        identifier=ref('helix_bronze_daily_dataload_stg_customers').identifier)| replace('\"',''),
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


SELECT  seq_stg_part.nextval as c_custkey, A.C_CODE, A.C_NAME, A.C_ADDRESS, B.n_nationkey as C_nation_key,
        A.C_PHONE, A.C_ACCTBAL, A.C_MKTSEGMENT, A.C_COMMENT,
        current_timestamp()  as LAST_UPDATE_DATE, 
      {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}, A.C_MODIFIED_DATE as C_MODIFIED_DATE
FROM 
    {{ ref('helix_bronze_daily_dataload_stg_customers') }} A
    LEFT JOIN {{ ref('helix_cdw_daily_dataload_silver_dim_nations') }} B ON B.N_NAME = A.C_NATION_NAME


{% if is_incremental() %}

  WHERE A.C_MODIFIED_DATE >  (select COALESCE(max(C_MODIFIED_DATE), '1900-01-01') from {{this}})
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
