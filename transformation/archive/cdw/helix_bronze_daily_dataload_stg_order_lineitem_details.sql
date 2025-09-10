--Model to load incremental data from RAW_ORDER_LINEITEM_DETAILS to STG_ORDER_LINEITEM_DETAILS as part of bronze layer
 
 --if value of materialized is 'table ' it will be  a full load else it is 'incremental'
 
{{ log("Task Name..... :"~model.original_file_path, info=True) }}  
{{ log("Target table name..... :"~this, info=True) }}  
--{{ log("Source table name..... :"~model.source_table_name, info=True) }}  
 
{{
    config(
        alias='STG_ORDER_LINEITEM_DETAILS',
        unique_key=["L_ORDER_NUMBER","L_ORDER_LINE_NUMBER"],
        materialized=var('type_of_load'),
        pre_hook=["{{ get_materialization() }}",
            "{{update_pre_data_load_task_run_stats(
        source('helix_poc_proj', 'RAW_ORDER_LINEITEM_DETAILS'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name') 
        )
                }}"],
        post_hook=[
               "{{ update_last_updated_timestamp(this,model.original_file_path) }}",
               "{{update_post_data_load_task_run_stats( 
               this,
               var('batch_name'),
               model.original_file_path ,
               'COMPLETED',
               'NA',
               var('where_clause_source_col_name'))
                }}"
               ]
 
    )
}}
 

 
SELECT  L_ORDER_NUMBER, L_ORDER_LINE_NUMBER, L_CUST_CODE, L_PART_CODE, L_SUPP_CODE, O_ORDERSTATUS, O_TOTALPRICE, O_ORDERDATE, O_ORDER_PRIORITY, O_CLERK, O_SHIP_PRIORITY, O_COMMENT, L_QUANTITY, L_EXTENDEDPRICE, L_DISCOUNT, L_TAX, L_RETURNFLAG, L_LINESTATUS, L_SHIPDATE, L_COMMITDATE, L_RECEIPTDATE, L_SHIPINSTRUCT, L_SHIPMODE, L_COMMENT, L_MODIFIED_DATE,
         {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
     {{ source('helix_poc_proj', 'RAW_ORDER_LINEITEM_DETAILS') }}
 
{% if is_incremental() %}
 
  WHERE L_MODIFIED_DATE >  (select COALESCE(max(L_MODIFIED_DATE), '1900-01-01') from {{this}})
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
