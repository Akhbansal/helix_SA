--Model to load incremental data from raw_part to stg_part as part of bronze layer
--defining the kind of load
--argumnets to the macros will be received from run time arg in dbt run command
{{
    config(
        materialized='incremental', 
        alias='STG_PART_RK',
        unique_key='p_part_code',
        pre_hook=[ " {{ get_rec_count( source('helix_poc_proj', 'RAW_PART'), 'P_MODIFIED_DATE' ) }} "] ,
        post_hook=[" {{ get_post_load_rec_count(this) }} "]
    )
}}

{{ log("FROM MODEL :", info=true ) }}

  SELECT *, '' as P_MFGR,  
    {{ get_ts_usr_acname() }} from
    {{ source('helix_poc_proj', 'RAW_PART') }}
    WHERE P_MODIFIED_DATE > (select COALESCE(max(P_MODIFIED_DATE), TO_DATE('1900-01-01')) FROM {{ this }}) 