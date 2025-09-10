--Model to load incremental data from raw_part to stg_part as part of bronze layer

 --if value of materialized is 'table ' it will be  a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}  
{{ log("Target table name..... :"~this, info=True) }}  

{{
    config( 
        materialized='incremental',
        alias='DIM_NATION',
        unique_key='n_name',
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

SELECT 
       seq_stg_part.nextval as n_nationkey,
       B.r_regionkey as n_regionkey , 
        A.c_nation_name as n_name, A.c_nation_comment as n_comment, 
        current_timestamp()  as LAS_UPDATE_DATE,
       {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}, A.C_MODIFIED_DATE as C_MODIFIED_DATE
FROM 
    {{ ref('helix_bronze_daily_dataload_stg_customers') }} A
    LEFT JOIN {{ ref('helix_cdw_daily_dataload_silver_dim_regions')}} B ON lower(A.c_region_name) = lower(b.r_name)
    QUALIFY row_number() over(partition by c_nation_name order by c_nation_name) =1 
    AND NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(A.c_nation_name) = lower(C.n_name))
