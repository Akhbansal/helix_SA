
--Model to load incremental data from STG_ECHO_CLINICAL_DEPARTMENT

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ECHO_CLINICAL_DEPARTMENT',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_STFSTATU'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}","TRUNCATE TABLE {{this}}"],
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

select  distinct
-- a.l_secfile AS NATIVE_DEPARTMENT_ID,
g.otext  AS CLINICAL_DEPARTMENT_DESCRIPTION,
'ECHO' AS DATA_SOURCE_NAME,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
from {{ ref('helix_stg_daily_echo_stg_stfstatu')}} a
join {{ ref('helix_stg_daily_echo_stg_drname')}} z
on a.dr_id = z.dr_id
join {{ ref('helix_stg_daily_echo_stg_facility')}} y
on a.fac_cd = y.fac_cd
join {{ ref('helix_stg_daily_echo_stg_secfile')}} g
on a.l_secfile = g.link
where trim(a.active123) = '1'
and full_name not like '%IPA%'


    

{% if is_incremental() %}
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        