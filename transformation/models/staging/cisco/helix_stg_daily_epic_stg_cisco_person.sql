
--Model to load incremental data from STG_CISCO_PERSON

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_PERSON',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco', 'RAW_PERSON'),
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
    (SELECT CASE WHEN MAX(PERSON_KEY)=NULL THEN 1 ELSE MAX(PERSON_KEY)+1 END AS PERSON_KEY FROM {{this}}) AS PERSON_KEY,
    RAW_PERSON.PERSONID AS PERSONID,
    RAW_PERSON.FIRSTNAME AS FIRSTNAME,
    RAW_PERSON.LASTNAME AS LASTNAME,
    RAW_PERSON.LOGINNAME AS LOGINNAME,
    RAW_PERSON.LOGINNAMESHADOW AS LOGINNAMESHADOW,
    RAW_PERSON.PASSWORD AS PASSWORD,
    RAW_PERSON.PASSWORDCHANGEREQUIRED AS PASSWORDCHANGEREQUIRED,
    RAW_PERSON.PASSWORDLASTCHANGEDTIME AS PASSWORDLASTCHANGEDTIME,
    RAW_PERSON.LOGINENABLED AS LOGINENABLED,
    RAW_PERSON.DESCRIPTION AS DESCRIPTION,
    RAW_PERSON.DELETED AS DELETED,
    RAW_PERSON.CHANGESTAMP AS CHANGESTAMP,
    RAW_PERSON.DEPARTMENTID AS DEPARTMENTID,
    RAW_PERSON.DATETIMESTAMP AS DATETIMESTAMP,
    RAW_PERSON.VERIFICATIONSTATUS AS VERIFICATIONSTATUS,
    RAW_PERSON.SSOENABLED AS SSOENABLED,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_PERSON.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source('helix_analytics_de_proj_raw_cisco','RAW_PERSON') }} RAW_PERSON
    
{% if is_incremental() %}
    WHERE RAW_PERSON.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CISCO_PERSON.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        