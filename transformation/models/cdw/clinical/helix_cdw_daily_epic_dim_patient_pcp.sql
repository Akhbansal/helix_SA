
--Model to load incremental data from DIM_PATIENT_PCP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='DIM_PATIENT_PCP',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_MERGEMRN'),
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

WITH with_ct AS (
    SELECT 
        pat_id
      , eff_new_dt
      , change_user_id
    FROM
        (
            SELECT 
                pat_id
              , eff_new_dt
              , change_user_id
              , RANK() OVER(
                    PARTITION BY pat_id
                  , eff_new_dt
                    ORDER BY
                        change_datetime DESC
                      , line DESC
                ) AS rk
            FROM
                {{ source('helix_analytics_de_proj_raw','RAW_CARE_TEAM_EDIT_HX')}}
        )
    WHERE
        rk = '1'
),
cte_2 as (
SELECT /*+ PARALLEL(pcp,8) PARALLEL(pt,8) PARALLEL(cr,8) PARALLEL(with_ct,8) */
    PCP.PAT_ID
  , PT.PAT_MRN_ID
  , PCP.PCP_PROV_ID
  , PCP.EFF_DATE
  , PCP.TERM_DATE
  , PCP.LINE
  , PCP.DELETED_YN
  , PCP.PCP_TYPE_C
  , MAX(PT.UPDATE_DATE) AS UPDATE_DATE
  , WITH_CT.CHANGE_USER_ID
  FROM
    {{ source('helix_analytics_de_proj_raw','RAW_PAT_PCP')}} pcp
    JOIN {{ source('helix_analytics_de_proj_raw','RAW_PATIENT')}} pt ON pt.pat_id = pcp.pat_id
    LEFT JOIN with_ct ON with_ct.pat_id = pcp.pat_id
                         AND pcp.eff_date = with_ct.eff_new_dt

GROUP BY
    pcp.pat_id
  , pt.pat_mrn_id
  , pcp.pcp_prov_id
  , pcp.eff_date
  , pcp.term_date
  , pcp.line
  , pcp.deleted_yn
  , pcp.pcp_type_c
  , with_ct.change_user_id

),

FINAL AS (
SELECT 
COALESCE(
                (SELECT MAX(PATIENT_PCP_ID_SK)
                FROM {{ source('helix_analytics_de_proj_cdw', 'DIM_PATIENT_PCP') }}), 1
        ) + ROW_NUMBER() OVER (ORDER BY STG_MERGEMRN.NEWPATIENTID) AS PATIENT_PCP_ID_SK,
STG_MERGEMRN.NEWPATIENTID	AS	PATIENT_ID,
DIM_PROVIDER.PROVIDER_ID_SK	AS PROVIDER_ID,
CTE_2.EFF_DATE AS PCP_FROM_DATE,
CASE
    WHEN CTE_2.DELETED_YN = 'Y' AND CTE_2.TERM_DATE IS NOT NULL THEN CTE_2.TERM_DATE
    WHEN CTE_2.DELETED_YN = 'Y' THEN CURRENT_TIMESTAMP()
    ELSE NULL
END AS PCP_TO_DATE,
DIM_PCP_PROVIDER.PCP_TYPE_ID_SK	AS PCP_TYPE_ID,
CTE_2.PAT_ID	AS	NATIVE_PATIENT_ID,
CTE_2.PCP_PROV_ID	AS	NATIVE_PCP_ID,
CTE_2.UPDATE_DATE	AS SOURCE_DATE,
CTE_2.LINE		AS	LINE,
CTE_2.PAT_MRN_ID	AS NATIVE_MRN,
STG_MERGEMRN.LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM CTE_2
LEFT JOIN {{ source ('helix_analytics_de_proj_stg','STG_MERGEMRN')}} STG_MERGEMRN
ON TO_VARCHAR(STG_MERGEMRN.MERGEMRNID) = TO_VARCHAR(CTE_2.pat_mrn_id)
LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_PROVIDER') }} DIM_PROVIDER
ON DIM_PROVIDER.NATIVE_PROVIDER_ID = CTE_2.pcp_prov_id
LEFT JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_PCP_PROVIDER') }} DIM_PCP_PROVIDER
ON DIM_PCP_PROVIDER.NATIVE_PCP_TYPE_ID = to_char(CTE_2.PCP_TYPE_C)
)

SELECT * FROM FINAL FINAL_CTE

{% if is_incremental() %}
    WHERE FINAL_CTE.LAST_MODIFIED_DATE > (select COALESCE(max(DIM_PATIENT_PCP.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        