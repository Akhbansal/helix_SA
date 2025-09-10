--Model to load incremental data from raw_part to stg_part as part of bronze layer

 --if value of materialized is 'table ' it will be  a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}  
{{ log("Target table name..... :"~this, info=True) }}  


{{
    config( 
        materialized='incremental',
        alias='DIM_REGION',
        unique_key='r_name' , 
        pre_hook=["{{ get_materialization() }}",
            "{{update_pre_data_load_task_run_stats(
        adapter.get_relation(
        database=ref('helix_bronze_daily_dataload_stg_customers').database,
        schema=ref('helix_bronze_daily_dataload_stg_customers').schema,
        identifier=ref('helix_bronze_daily_dataload_stg_customers').identifier)| replace('\"',''),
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

SELECT  seq_stg_part.nextval as r_regionkey,  
        A.c_region_name as r_name, A.c_region_comment as r_comment,
        current_timestamp()  as LAST_UPDATE_DATE,
       {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}, A.C_MODIFIED_DATE as C_MODIFIED_DATE
FROM 
    {{ ref('helix_bronze_daily_dataload_stg_customers')}} A
WHERE 
    NOT EXISTS (select 1 from {{this}} B where lower(B.r_name) = lower(A.c_region_name))
    -- AND A.C_MODIFIED_DATE >  (select COALESCE(max(C_MODIFIED_DATE), '1900-01-01') from {{this}})
    QUALIFY row_number() over(partition by A.c_region_name order by A.c_region_name) =1
