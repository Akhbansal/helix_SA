
--Model to load incremental data from STG_CLARITY_COVERAGE_GROUPER

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_COVERAGE_GROUPER',
    unique_key='COVERAGE_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_CLARITY_GROUPER'),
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


WITH CTE AS (
    SELECT P.Payor_id AS COVERGAGE_ID, P.GROUPER_CODE, P.GROUPER_TYPE, P.GROUP_ID, P.GROUP_DESCRIPTION,LAST_MODIFIED_DATE FROM (

        SELECT 1 AS GROUPER_CODE, 'EPM' AS GROUPER_TYPE, payor_id, cast(EPM.rpt_grp_one as varchar) AS GROUP_ID, EPM.rpt_grp_one AS GROUP_DESCRIPTION, EPM.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_epm") }}  EPM
        WHERE EPM.rpt_grp_one IS NOT NULL

        UNION

        SELECT 2 AS GROUPER_CODE, 'EPM' AS GROUPER_TYPE, payor_id, cast(EPM.rpt_grp_TWO as varchar) AS GROUP_ID, EPM.rpt_grp_TWO AS GROUP_DESCRIPTION, EPM.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_epm") }}  EPM
        WHERE EPM.rpt_grp_TWO IS NOT NULL

        UNION

        SELECT 4 AS GROUPER_CODE, 'EPM' AS GROUPER_TYPE, payor_id, cast(EPM.RPT_GRP_FOUR as varchar) AS GROUP_ID, EPM.RPT_GRP_FOUR AS GROUP_DESCRIPTION, EPM.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_epm") }}  EPM
        WHERE EPM.RPT_GRP_FOUR IS NOT NULL

        UNION

        SELECT 6 AS GROUPER_CODE, 'EPM' AS GROUPER_TYPE, payor_id, cast(EPM.RPT_GRP_SIX as varchar) AS GROUP_ID, EPM.RPT_GRP_SIX AS GROUP_DESCRIPTION, EPM.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_epm") }}  EPM
        WHERE EPM.RPT_GRP_SIX IS NOT NULL

        UNION

        SELECT 7 AS GROUPER_CODE, 'EPM' AS GROUPER_TYPE, payor_id, cast(EPM.RPT_GRP_SEVEN as varchar) AS GROUP_ID, EPM.RPT_GRP_SEVEN AS GROUP_DESCRIPTION, EPM.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_epm") }}  EPM
        WHERE EPM.RPT_GRP_SEVEN IS NOT NULL

        UNION

        SELECT 13 AS GROUPER_CODE, 'EPM' AS GROUPER_TYPE, payor_id, cast(STG_CLARITY_EPM_2.RPT_GRP_THIRTEEN_C as varchar) AS GROUP_ID, ZC13.NAME AS GROUP_DESCRIPTION, STG_CLARITY_EPM_2.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_epm_2") }} STG_CLARITY_EPM_2 
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_epm_rpt_grp_13") }} ZC13 ON ZC13.RPT_GRP_THIRTEEN_C = STG_CLARITY_EPM_2.RPT_GRP_THIRTEEN_C
        WHERE STG_CLARITY_EPM_2.RPT_GRP_THIRTEEN_C IS NOT NULL

        UNION

        SELECT 17 AS GROUPER_CODE, 'EPM' AS GROUPER_TYPE, payor_id, cast(STG_CLARITY_EPM_2.RPT_GRP_SEVENTEEN_C as varchar) AS GROUP_ID, ZC17.NAME AS GROUP_DESCRIPTION, STG_CLARITY_EPM_2.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE
        FROM {{ ref("helix_stg_daily_epic_stg_clarity_epm_2") }} STG_CLARITY_EPM_2
        JOIN {{ ref("helix_stg_daily_epic_stg_clarity_zc_epm_rpt_grp_17") }} ZC17 ON ZC17.RPT_GRP_SEVENTEEN_C = STG_CLARITY_EPM_2.RPT_GRP_SEVENTEEN_C
        WHERE STG_CLARITY_EPM_2.RPT_GRP_SEVENTEEN_C IS NOT NULL
    )P
    ORDER BY P.Payor_id , P.GROUPER_CODE
)

        
SELECT 
    CTE.GROUP_DESCRIPTION AS GROUP_DESCRIPTION,
    CAST(CTE.GROUPER_CODE AS VARCHAR) AS GROUPER_CODE,
    CTE.GROUPER_TYPE AS GROUPER_TYPE,
    STG_CLARITY_GROUPER.GROUPER_NAME AS GROUPER_NAME,
    IFF(COVERAGE_ID IS NOT NULL, COVERAGE_ID,NULL)  AS COVERAGE_ID,
    cast(CTE.GROUP_ID as varchar) AS GROUP_ID,
    'EPIC' AS DATA_SOURCE_NAME,
    CTE.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    CTE
    LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_grouper') }} STG_CLARITY_GROUPER 
    ON CTE.GROUPER_CODE = STG_CLARITY_GROUPER.GROUPER_CODE
	
    LEFT JOIN {{ ref('helix_stg_daily_epic_stg_clarity_fin_coverage_dim') }} FIN_STG_COVERAGE_DIM 
	ON TO_NUMBER(FIN_STG_COVERAGE_DIM.NATIVE_KEY_ID)=COVERAGE_ID AND CTE.GROUPER_TYPE='EPM'-- AND FIN_STG_COVERAGE_DIM.IS_PAYOR_YN='Y'
	

{% if is_incremental() %}
    WHERE CTE.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_COVERAGE_GROUPER.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        