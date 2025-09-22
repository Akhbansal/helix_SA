--Model to load incremental data from FACT_ENCOUNTER_READMISSION_RAD
--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_ENCOUNTER_READMISSION_RAD',
    unique_key='READMIT_ID',
    pre_hook=["{{ get_materialization() }}",
              "TRUNCATE TABLE IF EXISTS {{ this }}",
              "{{ set_query_tagging() }}"],
    post_hook=[
        "{{ update_last_updated_timestamp(this, model.original_file_path) }}",
        "{{ update_post_data_load_task_run_stats(this, var('batch_name'), model.original_file_path, 'COMPLETED', 'NA', var('where_clause_source_col_name')) }}"
    ]
) }}

WITH base AS (
    SELECT
        r.READM_ID,
        r.ADM_DIS_GRP_ID,
        r.PATIENT_ID,
        r.MRN,
        r.INPATIENT_ID,

        CASE 
            WHEN iag.MEASURE_TYPE_ID IN (2,4) THEN r.INDX_ADM_DIS_GRP_ID
            WHEN r.CMS_YN=1 AND iag.MEASURE_TYPE_ID IN (1,3) THEN iag.GRP_MEASURE_ID
        END AS INDEX_ADMIT_DISPOSITION_GROUP_ID,

        r.READM_WIN_ID,

        CASE 
            WHEN iag.MEASURE_TYPE_ID IN (2,4) THEN noncms.INDX_ADM_ID
            WHEN r.CMS_YN=1 AND iag.MEASURE_TYPE_ID IN (1,3) THEN cms.INDX_ADM_ID
        END AS INDEX_ADMIT_ID,

        r.ADM_TYPE_ID,
        r.NATIVE_ACCT_NUM_ID,
        r.AGE,
        r.ADM_DATE,
        r.ADM_ATTEND_ID,
        r.ADM_NS_ID,
        r.DISCH_DATE,
        r.DISCH_ATTEND_ID,
        r.DISCH_NS_ID,
        r.READM_CNT,
        r.ER_VISIT_ID,
        r.DISPOSITION_ID,
        r.DRG_ID,
        r.FACILITY_ID,
        r.INSURANCE_ID,
        r.SERVICE_ID,
        r.PRMRY_ICD_DX_VER_NUM,
        r.PRMRY_ICD_DX_ID,
        r.PRMRY_ICD_SX_VER_NUM,
        r.PRMRY_ICD_SX_ID,
        r.PROVIDER_ID,
        r.CMS_YN,
        iag.MEASURE_TYPE_ID AS READM_MEASURE_TYPE_ID,

        -- Derived surrogate key (incremental safe)
        (SELECT COALESCE(MAX(READMIT_ID),0) + ROW_NUMBER() OVER() 
         FROM {{ this }}) AS READMIT_ID

    FROM {{ source('helix_analytics_de_proj_cdw','STG_RAD_FACT_READM') }} r
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_READMISSION_DISPOSITION_GROUP') }} adg
      ON r.ADM_DIS_GRP_ID = adg.ADM_DIS_GRP_ID
    JOIN {{ source('helix_analytics_de_proj_cdw','DIM_GRP_MEASURE_TYPE') }} iag
      ON r.INDX_ADM_DIS_GRP_ID = iag.ADM_DIS_GRP_ID

    LEFT JOIN (
        SELECT INDX_ADM_ID, READMISSION_INDEX_ADMIT_ID
        FROM {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_READMISSION_INDX') }}
        WHERE READMIT_MEASURE_TYPE_ID IN (1,3)
    ) cms ON cms.READMISSION_INDEX_ADMIT_ID = r.INDX_ADM_ID

    LEFT JOIN (
        SELECT INDX_ADM_ID, READMISSION_INDEX_ADMIT_ID
        FROM {{ source('helix_analytics_de_proj_cdw','FACT_ENCOUNTER_READMISSION_INDX') }}
        WHERE READMIT_MEASURE_TYPE_ID IN (2,4)
    ) noncms ON noncms.READMISSION_INDEX_ADMIT_ID = r.INDX_ADM_ID

    WHERE adg.PROCESS_FLAG='Y'

    {% if is_incremental() %}
      AND r.ADM_DATE > (
            SELECT COALESCE(MAX(ADM_DATE),'1900-01-01') 
            FROM {{ this }}
      )
    {% endif %}
),

with_icd AS (
    SELECT
        b.*,
        dx.ICD_DESC AS ICD_DX_DESC,
        dx.ICD_CODE AS ICD_DX_CODE
    FROM base b
    LEFT JOIN {{ source('helix_analytics_de_proj_cdw','STG_VW_LOOKUP_ICD') }} dx
      ON dx.MEDICAL_TYPE_CODE = $$M_Type_DX
     AND dx.ICD_ID = b.PRMRY_ICD_DX_ID
     AND dx.ICD_VER_NUM = b.PRMRY_ICD_DX_VER_NUM
)

SELECT * 
FROM with_icd

{% if is_incremental() %}
WHERE {{ get_ts_usr_acname(var('batch_name'), var('job_name')) }}
{% endif %};
