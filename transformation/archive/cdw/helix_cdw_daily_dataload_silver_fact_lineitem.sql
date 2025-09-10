--if value of materialized is 'table ' it will be  a full load else it is 'incremental'
{{ log("Task Name..... :"~model.original_file_path, info=True) }}  
{{ log("Target table name..... :"~this, info=True) }}
 
{% set table_ref = ref('helix_bronze_daily_dataload_stg_order_lineitem_details') %}
{% set full_table_name = adapter.get_relation(
    database=table_ref.database,
    schema=table_ref.schema,
    identifier=table_ref.identifier
) %}
{% set unquoted_full_table_name = full_table_name| replace('\"','') %}
{{ log("Source table name..... :" ~unquoted_full_table_name, info=True) }}
{{
    config(
        materialized=var('type_of_load'),
        alias='FACT_LINEITEM',
        unique_key=['L_ORDERKEY','L_ORDER_LINE_NUMBER'],
        pre_hook=["{{ get_materialization() }}",
            "{{update_pre_data_load_task_run_stats(
        adapter.get_relation(
        database=ref('helix_bronze_daily_dataload_stg_order_lineitem_details').database,
        schema=ref('helix_bronze_daily_dataload_stg_order_lineitem_details').schema,
        identifier=ref('helix_bronze_daily_dataload_stg_order_lineitem_details').identifier)| replace('\"',''),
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
 

 
SELECT  O_ORDERKEY as L_ORDERKEY,
        L_ORDER_LINE_NUMBER, C.P_PARTKEY AS L_PARTKEY, D.S_SUPPKEY AS L_SUPPKEY,L_ORDER_LINE_NUMBER AS L_LINENUMBER , L_QUANTITY, L_EXTENDEDPRICE, L_DISCOUNT, L_TAX, L_RETURNFLAG, L_LINESTATUS, L_SHIPDATE, L_COMMITDATE, L_RECEIPTDATE, L_SHIPINSTRUCT, L_SHIPMODE, L_COMMENT,
       {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }},A.L_MODIFIED_DATE
FROM
    {{ ref('helix_bronze_daily_dataload_stg_order_lineitem_details')}} A
    LEFT JOIN {{ ref('helix_cdw_daily_dataload_silver_fact_orders')}} B on A.L_ORDER_NUMBER = B.O_ORDER_NUMBER
    LEFT JOIN DA_HELIX_DB_TEST.HELIX_CDW.DIM_PART C ON A.L_PART_CODE = C.P_PART_CODE
    LEFT JOIN DA_HELIX_DB_TEST.HELIX_CDW.DIM_SUPPLIER D on A.L_SUPP_CODE = D.S_SUPP_CODE
 
 
{% if is_incremental() %}
 
  WHERE A.L_MODIFIED_DATE >  (select COALESCE(max(L_MODIFIED_DATE), '1900-01-01') from {{this}})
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
