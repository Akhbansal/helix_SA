
--Model to load incremental data from STG_clarity_pat_enc_hsp_transfer

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PAT_ENC_HSP_TRANSFER',
    unique_key=[],
   pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PAT_ENC_HSP'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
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

With CTE as (SELECT P.PAT_ENC_CSN_ID as PAT_ENC_CSN_ID ,
P.HOSP_ADMSN_TIME as HOSP_ADMSN_TIME,
ref.POS_ID as POS_ID ,
ref.POS_NAME as POS_NAME,
ref.POS_TYPE as POS_TYPE
from   {{ source('helix_analytics_de_proj_raw', 'RAW_PAT_ENC_HSP') }} p

     left join  {{ source('helix_analytics_de_proj_raw', 'RAW_PAT_ENC_HSP_2') }} pat 
        on p.pat_enc_csn_id =  pat.pat_enc_csn_id
     left join {{ source('helix_analytics_de_proj_raw', 'RAW_CLARITY_POS') }} ref
        on pat.ADM_SRC_POS_ID  = ref.pos_id
      WHERE p.HOSP_ADMSN_TIME > TO_DATE('{{ var('stg_clarity_pat_enc_hsp_transfer')['HOSP_ADMSN_TIME'] }}' ,'DD-MON-YY')
     and upper(pos_type) like '%HOSPITAL%' 
     and (pat.ADM_SRC_POS_ID is null 
        or pat.ADM_SRC_POS_ID not in {{ var('stg_clarity_pat_enc_hsp_transfer')['ADM_SRC_POS_ID'] }} )
    and substr(ref.pos_name,1,5) not in {{ var('stg_clarity_pat_enc_hsp_transfer')['POS_NAME'] }} 
)
        
SELECT 
    CTE.PAT_ENC_CSN_ID AS PAT_ENC_CSN_ID,
    CTE.HOSP_ADMSN_TIME AS HOSP_ADMSN_TIME,
    CTE.POS_ID AS POS_ID,
    CTE.POS_NAME AS POS_NAME,
    CTE.POS_TYPE AS POS_TYPE,
    'EPIC' AS DATA_SOURCE_NAME,
    SYSDATE() as LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM CTE
    
{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        