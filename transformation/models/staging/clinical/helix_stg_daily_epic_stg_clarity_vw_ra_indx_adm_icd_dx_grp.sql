
--Model to load incremental data from STG_VW_RA_INDX_ADM_ICD_DX_GRP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_VW_RA_INDX_ADM_ICD_DX_GRP',
    unique_key='INDX_ADM_GRP_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'DIM_INDX_READMISSION_DIAGNOSIS'),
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



WITH CTE as (

    SELECT
    X.INDEX_ADMIT_GROUP_ID_SK as INDX_ADM_GRP_ID
                    , X.INDEX_ADMIT_GROUP_NAME as INDX_ADM_GRP_NAME
                    , X.INDEX_ADMIT_ICD_DIAGNOSIS_ID as INDX_ADM_ICD_DX_ID
                    , X.ICD_DIAGNOSIS_VERSION_NUMBER as ICD_DX_VER_NUM
                    , X.SCNDRY_ICD_DIAGNOSIS_INDICATOR as SCNDRY_ICD_DX_IND
                    , X.ICD_DIAGNOSIS_EXCL_INDICATOR as ICD_DX_EXCL_IND
                    , X.ICD9DX_ID as ICD9DXID --ICD_DX_ID -- 9/16 Need to rename from ICD9DXID to ICD_DX_ID
                    , X.ICD9DX_CODE as ICD9DXCODE --ICD_DX_CODE --9/16 Need to rename from ICD9DXCODE to ICD_DX_CODE
                    , X.ICD9DX_DESCRIPTION  as ICD9DXDESC --ICD_DX_DESC --9/16 Need to rename from ICD9DXDESC to ICD_DX_DESC
                    ,X.READMIT_MEASURE_TYPE_ID_SK as READM_MEASURE_TYPE_ID--Added on 10/17
    FROM
    ( --ICD9DX
    SELECT IAGRP.INDEX_ADMIT_GROUP_ID_SK
                    , IAGRP.INDEX_ADMIT_GROUP_NAME
                    , IADX.INDEX_ADMIT_ICD_DIAGNOSIS_ID
                    , IADX.ICD_DIAGNOSIS_VERSION_NUMBER
                    , IADX.SCNDRY_ICD_DIAGNOSIS_INDICATOR
                    , IADX.ICD_DIAGNOSIS_EXCL_INDICATOR
                    , DX.ICD9DX_ID
                    , DX.ICD9DX_CODE
                    , DX.ICD9DX_DESCRIPTION
                    ,IAGRP.READMIT_MEASURE_TYPE_ID_SK--Added on 10/17
    --SELECT COUNT(1)
    FROM {{ source("helix_analytics_de_proj_cdw", "DIM_INDX_READMISSION_DIAGNOSIS") }} IADX
    INNER JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_READM_DIAGNOSIS_INDEX_GROUP_MAP") }} MAPG
    ON IADX.INDEX_ADMIT_ICD_DIAGNOSIS_CODE = MAPG.INDEX_ADMIT_ICD_DIAGNOSIS_ID AND IADX.ICD_DIAGNOSIS_VERSION_NUMBER=9
    INNER JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_ADMISSION_INDEX_GROUP") }}  IAGRP
    ON MAPG.INDEX_ADMIT_GROUP_ID = IAGRP.INDEX_ADMIT_GROUP_CODE
    INNER JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_ICD9_DIAGNOSIS_CODE") }} DX
    ON IADX.ICD_DIAGNOSIS_ID = DX.ICD9DX_ID
    --WHERE IAGRP.INDX_ADM_GRP_ID NOT IN (1,6) AND DX.ICD9DXCODE NOT IN ('365.21')   --- Added on 11/15/2016 TO REMOVE Glaucoma code in CHF
    ------------
    UNION ALL
    ------------
    --ICD10DX
    SELECT IAGRP.INDEX_ADMIT_GROUP_ID_SK
                    , IAGRP.INDEX_ADMIT_GROUP_NAME
                    , IADX.INDEX_ADMIT_ICD_DIAGNOSIS_ID
                    , IADX.ICD_DIAGNOSIS_VERSION_NUMBER
                    , IADX.SCNDRY_ICD_DIAGNOSIS_INDICATOR
                    , IADX.ICD_DIAGNOSIS_EXCL_INDICATOR
                    , DX.ICD9DX_ID
                    , DX.ICD9DX_CODE
                    , DX.ICD9DX_DESCRIPTION
                    ,IAGRP.READMIT_MEASURE_TYPE_ID_SK--Added on 10/17
    --SELECT COUNT(1)
    FROM {{ source("helix_analytics_de_proj_cdw", "DIM_INDX_READMISSION_DIAGNOSIS") }} IADX
    INNER JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_READM_DIAGNOSIS_INDEX_GROUP_MAP") }} MAPG
    ON IADX.INDEX_ADMIT_ICD_DIAGNOSIS_CODE = MAPG.INDEX_ADMIT_ICD_DIAGNOSIS_ID AND IADX.ICD_DIAGNOSIS_VERSION_NUMBER=10
    INNER JOIN {{ source("helix_analytics_de_proj_cdw", "DIM_ADMISSION_INDEX_GROUP") }} IAGRP
    ON MAPG.INDEX_ADMIT_GROUP_ID = IAGRP.INDEX_ADMIT_GROUP_CODE
    INNER JOIN  {{ source("helix_analytics_de_proj_cdw", "DIM_ICD9_DIAGNOSIS_CODE") }} DX
    ON IADX.ICD_DIAGNOSIS_ID = DX.ICD9DX_ID
    ) X
    ORDER BY X.INDEX_ADMIT_GROUP_ID_SK, X.ICD9DX_CODE
)

        
SELECT 
    CTE.INDX_ADM_GRP_ID AS INDX_ADM_GRP_ID,
    CTE.INDX_ADM_GRP_NAME AS INDX_ADM_GRP_NAME,
    CTE.INDX_ADM_ICD_DX_ID AS INDX_ADM_ICD_DX_ID,
    CTE.ICD_DX_VER_NUM AS ICD_DX_VER_NUM,
    CTE.SCNDRY_ICD_DX_IND AS SCNDRY_ICD_DX_IND,
    CTE.ICD_DX_EXCL_IND AS ICD_DX_EXCL_IND,
    CTE.ICD9DXID AS ICD9DXID,
    CTE.ICD9DXCODE AS ICD9DXCODE,
    CTE.ICD9DXDESC AS ICD9DXDESC,
    CTE.READM_MEASURE_TYPE_ID AS READM_MEASURE_TYPE_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    

{% if is_incremental() %}
    -- WHERE CTE.nan > (select COALESCE(max(STG_VW_RA_INDX_ADM_ICD_DX_GRP.nan), '1900-01-01') from {{this}})
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(CTE.INDX_ADM_GRP_ID) = lower(C.INDX_ADM_GRP_ID))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        