
--Model to load incremental data from STG_ECHO_CLINICAL_DIVISION

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_ECHO_CLINICAL_DIVISION',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_SECFILE'),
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


        
SELECT 
    CASE 
        WHEN STG_STFSTATU.SECNUM = 1 THEN STG_SECFILE.S01
        WHEN STG_STFSTATU.SECNUM = 2 THEN STG_SECFILE.S02
        WHEN STG_STFSTATU.SECNUM = 3 THEN STG_SECFILE.S03
        WHEN STG_STFSTATU.SECNUM = 4 THEN STG_SECFILE.S04
        WHEN STG_STFSTATU.SECNUM = 5 THEN STG_SECFILE.S05
        WHEN STG_STFSTATU.SECNUM = 6 THEN STG_SECFILE.S06
        WHEN STG_STFSTATU.SECNUM = 7 THEN STG_SECFILE.S07
        WHEN STG_STFSTATU.SECNUM = 8 THEN STG_SECFILE.S08
        WHEN STG_STFSTATU.SECNUM = 9 THEN STG_SECFILE.S09
        WHEN STG_STFSTATU.SECNUM = 10 THEN STG_SECFILE.S10
        WHEN STG_STFSTATU.SECNUM = 11 THEN STG_SECFILE.S11
        WHEN STG_STFSTATU.SECNUM = 12 THEN STG_SECFILE.S12
        WHEN STG_STFSTATU.SECNUM = 13 THEN STG_SECFILE.S13
        WHEN STG_STFSTATU.SECNUM = 14 THEN STG_SECFILE.S14
        WHEN STG_STFSTATU.SECNUM = 15 THEN STG_SECFILE.S15
        WHEN STG_STFSTATU.SECNUM = 16 THEN STG_SECFILE.S16
        WHEN STG_STFSTATU.SECNUM = 17 THEN STG_SECFILE.S17
        WHEN STG_STFSTATU.SECNUM = 18 THEN STG_SECFILE.S18
        WHEN STG_STFSTATU.SECNUM = 19 THEN STG_SECFILE.S19
        WHEN STG_STFSTATU.SECNUM = 20 THEN STG_SECFILE.S20
        WHEN STG_STFSTATU.SECNUM = 21 THEN STG_SECFILE.S21
        WHEN STG_STFSTATU.SECNUM = 22 THEN STG_SECFILE.S22
        ELSE 'BLANK'
    END AS CLINICAL_DIVISION_DESCRIPTION,
    STG_SECFILE.sec_cd AS SEC_CD,
    'ECHO' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref("helix_stg_daily_echo_stg_secfile") }} STG_SECFILE
    LEFT JOIN 
    {{ ref('helix_stg_daily_echo_stg_stfstatu') }} STG_STFSTATU 
	ON STG_STFSTATU.L_SECFILE = STG_SECFILE.LINK
    INNER JOIN {{ ref('helix_stg_daily_echo_stg_drname') }} STG_DRNAME ON STG_STFSTATU.DR_ID = STG_DRNAME.DR_ID
    INNER JOIN {{ ref('helix_stg_daily_echo_stg_facility') }} STG_FACILITY ON STG_STFSTATU.FAC_CD = STG_FACILITY.FAC_CD
    WHERE trim(STG_STFSTATU.ACTIVE123) = '1'
    AND FULL_NAME NOT LIKE '%IPA%'
    AND STG_STFSTATU.FAC_CD NOT LIKE 'MHMO'
    AND STG_STFSTATU.SECNUM > 0
	

{% if is_incremental() %}
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        