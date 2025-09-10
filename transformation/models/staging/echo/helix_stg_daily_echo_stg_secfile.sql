
--Model to load incremental data from STG_ECHO_secfile

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_SECFILE',
    unique_key="sec_cd",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_echo', 'RAW_ECHO_SECFILE'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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
    RAW_SECFILE.sec_cd AS sec_cd,
    RAW_SECFILE.otext AS otext,
    RAW_SECFILE.s01 AS s01,
    RAW_SECFILE.s02 AS s02,
    RAW_SECFILE.s03 AS s03,
    RAW_SECFILE.s04 AS s04,
    RAW_SECFILE.s05 AS s05,
    RAW_SECFILE.s06 AS s06,
    RAW_SECFILE.s07 AS s07,
    RAW_SECFILE.s08 AS s08,
    RAW_SECFILE.s09 AS s09,
    RAW_SECFILE.s10 AS s10,
    RAW_SECFILE.s11 AS s11,
    RAW_SECFILE.s12 AS s12,
    RAW_SECFILE.s13 AS s13,
    RAW_SECFILE.s14 AS s14,
    RAW_SECFILE.s15 AS s15,
    RAW_SECFILE.s16 AS s16,
    RAW_SECFILE.s17 AS s17,
    RAW_SECFILE.s18 AS s18,
    RAW_SECFILE.s19 AS s19,
    RAW_SECFILE.s20 AS s20,
    RAW_SECFILE.s21 AS s21,
    RAW_SECFILE.s22 AS s22,
    RAW_SECFILE.s23 AS s23,
    RAW_SECFILE.s24 AS s24,
    RAW_SECFILE.s25 AS s25,
    RAW_SECFILE.s26 AS s26,
    RAW_SECFILE.s27 AS s27,
    RAW_SECFILE.s28 AS s28,
    RAW_SECFILE.s29 AS s29,
    RAW_SECFILE.s30 AS s30,
    RAW_SECFILE.note AS note,
    RAW_SECFILE.link AS link,
    RAW_SECFILE.fac_cd AS fac_cd,
    RAW_SECFILE.s31 AS s31,
    RAW_SECFILE.s32 AS s32,
    RAW_SECFILE.s33 AS s33,
    RAW_SECFILE.s34 AS s34,
    RAW_SECFILE.s35 AS s35,
    RAW_SECFILE.s36 AS s36,
    RAW_SECFILE.s37 AS s37,
    RAW_SECFILE.s38 AS s38,
    RAW_SECFILE.s39 AS s39,
    RAW_SECFILE.s40 AS s40,
    RAW_SECFILE.s41 AS s41,
    RAW_SECFILE.s42 AS s42,
    RAW_SECFILE.s43 AS s43,
    RAW_SECFILE.s44 AS s44,
    RAW_SECFILE.s45 AS s45,
    RAW_SECFILE.s46 AS s46,
    RAW_SECFILE.s47 AS s47,
    RAW_SECFILE.s48 AS s48,
    RAW_SECFILE.s49 AS s49,
    RAW_SECFILE.s50 AS s50,
    RAW_SECFILE.s51 AS s51,
    RAW_SECFILE.s52 AS s52,
    RAW_SECFILE.s53 AS s53,
    RAW_SECFILE.s54 AS s54,
    RAW_SECFILE.s55 AS s55,
    RAW_SECFILE.s56 AS s56,
    RAW_SECFILE.s57 AS s57,
    RAW_SECFILE.s58 AS s58,
    RAW_SECFILE.s59 AS s59,
    RAW_SECFILE.s60 AS s60,
    RAW_SECFILE.s61 AS s61,
    RAW_SECFILE.s62 AS s62,
    RAW_SECFILE.s63 AS s63,
    RAW_SECFILE.s64 AS s64,
    RAW_SECFILE.s65 AS s65,
    RAW_SECFILE.s66 AS s66,
    RAW_SECFILE.s67 AS s67,
    RAW_SECFILE.s68 AS s68,
    RAW_SECFILE.s69 AS s69,
    RAW_SECFILE.s70 AS s70,
    RAW_SECFILE.s71 AS s71,
    RAW_SECFILE.s72 AS s72,
    RAW_SECFILE.s73 AS s73,
    RAW_SECFILE.s74 AS s74,
    RAW_SECFILE.s75 AS s75,
    RAW_SECFILE.s76 AS s76,
    RAW_SECFILE.s77 AS s77,
    RAW_SECFILE.s78 AS s78,
    RAW_SECFILE.s79 AS s79,
    RAW_SECFILE.s80 AS s80,
    RAW_SECFILE.s81 AS s81,
    RAW_SECFILE.s82 AS s82,
    RAW_SECFILE.s83 AS s83,
    RAW_SECFILE.s84 AS s84,
    RAW_SECFILE.s85 AS s85,
    RAW_SECFILE.s86 AS s86,
    RAW_SECFILE.s87 AS s87,
    RAW_SECFILE.s88 AS s88,
    RAW_SECFILE.s89 AS s89,
    RAW_SECFILE.s90 AS s90,
    RAW_SECFILE.s91 AS s91,
    RAW_SECFILE.s92 AS s92,
    RAW_SECFILE.s93 AS s93,
    RAW_SECFILE.s94 AS s94,
    RAW_SECFILE.s95 AS s95,
    RAW_SECFILE.s96 AS s96,
    RAW_SECFILE.s97 AS s97,
    RAW_SECFILE.s98 AS s98,
    RAW_SECFILE.s99 AS s99,
    'ECHO' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_echo", "RAW_ECHO_SECFILE") }} RAW_SECFILE
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_SECFILE.sec_cd) = lower(C.sec_cd))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        