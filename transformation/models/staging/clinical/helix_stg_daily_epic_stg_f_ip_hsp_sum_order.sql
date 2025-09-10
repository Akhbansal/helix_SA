
--Model to load incremental data from STG_F_IP_HSP_SUM_ORDER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_F_IP_HSP_SUM_ORDER',
    unique_key='ORDER_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_F_IP_HSP_SUM_ORDER'),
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
    RAW_F_IP_HSP_SUM_ORDER.ORDER_ID AS ORDER_ID,
    RAW_F_IP_HSP_SUM_ORDER.ORDER_DATE AS ORDER_DATE,
    RAW_F_IP_HSP_SUM_ORDER.ORDER_DATETIME AS ORDER_DATETIME,
    RAW_F_IP_HSP_SUM_ORDER.ORDER_PAT_DEPT_ID AS ORDER_PAT_DEPT_ID,
    RAW_F_IP_HSP_SUM_ORDER.ORDERING_USER_ID AS ORDERING_USER_ID,
    RAW_F_IP_HSP_SUM_ORDER.ORDERING_PROV_ID AS ORDERING_PROV_ID,
    RAW_F_IP_HSP_SUM_ORDER.AUTH_PROV_ID AS AUTH_PROV_ID,
    RAW_F_IP_HSP_SUM_ORDER.ORDER_MODE AS ORDER_MODE,
    RAW_F_IP_HSP_SUM_ORDER.ORDERING_MODE_C AS ORDERING_MODE_C,
    RAW_F_IP_HSP_SUM_ORDER.HOSP_ADMSN_DATE AS HOSP_ADMSN_DATE,
    RAW_F_IP_HSP_SUM_ORDER.HOSP_DISCH_DATE AS HOSP_DISCH_DATE,
    RAW_F_IP_HSP_SUM_ORDER.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    RAW_F_IP_HSP_SUM_ORDER.PAT_ID AS PAT_ID,
    RAW_F_IP_HSP_SUM_ORDER.CPOE_BOOL AS CPOE_BOOL,
    RAW_F_IP_HSP_SUM_ORDER.WRITTEN_BOOL AS WRITTEN_BOOL,
    RAW_F_IP_HSP_SUM_ORDER.REORDERED_C AS REORDERED_C,
    RAW_F_IP_HSP_SUM_ORDER.PRL_ORDERSET_ID AS PRL_ORDERSET_ID,
    RAW_F_IP_HSP_SUM_ORDER.PREF_LIST_ID AS PREF_LIST_ID,
    RAW_F_IP_HSP_SUM_ORDER.USER_ORDERSET_BOOL AS USER_ORDERSET_BOOL,
    RAW_F_IP_HSP_SUM_ORDER.PRL_ORDERSET_SESSION AS PRL_ORDERSET_SESSION,
    RAW_F_IP_HSP_SUM_ORDER.TYPE_PREF_LIST_C AS TYPE_PREF_LIST_C,
    RAW_F_IP_HSP_SUM_ORDER.PER_PROTOCOL_BOOL AS PER_PROTOCOL_BOOL,
    RAW_F_IP_HSP_SUM_ORDER.ORDERED_MEDD AS ORDERED_MEDD,
    RAW_F_IP_HSP_SUM_ORDER.IS_OPIOID_ANALGESIC_BOOL AS IS_OPIOID_ANALGESIC_BOOL,
    RAW_F_IP_HSP_SUM_ORDER.PREFERENCE_LIST_TYPE_C AS PREFERENCE_LIST_TYPE_C,
    RAW_F_IP_HSP_SUM_ORDER.EXCLUDE_FROM_CPOE_BOOL AS EXCLUDE_FROM_CPOE_BOOL,
    RAW_F_IP_HSP_SUM_ORDER.MOBILE_BOOL AS MOBILE_BOOL,
    RAW_F_IP_HSP_SUM_ORDER.MEDICATION_ORDER_BOOL AS MEDICATION_ORDER_BOOL,
    RAW_F_IP_HSP_SUM_ORDER.ORDER_SOURCE_C AS ORDER_SOURCE_C,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw", "RAW_F_IP_HSP_SUM_ORDER") }} RAW_F_IP_HSP_SUM_ORDER
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_F_IP_HSP_SUM_ORDER.ORDER_ID) = lower(C.ORDER_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        