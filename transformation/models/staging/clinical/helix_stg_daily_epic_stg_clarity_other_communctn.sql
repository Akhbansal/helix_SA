
--Model to load incremental data from STG_CLARITY_OTHER_COMMUNCTN

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_OTHER_COMMUNCTN',
    unique_key='PAT_ID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_OTHER_COMMUNCTN'),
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

WITH WITH_CPHONE AS (
    SELECT 
        PAT_ID,
        CELL_PHONE,
        MIN(
            CASE
                WHEN CONTACT_PRIORITY = 999 THEN LINE
                ELSE CONTACT_PRIORITY
            END
        ) AS MIN_C
    FROM
        (
            SELECT 
                PAT_ID,
                LINE,
                NVL(CONTACT_PRIORITY,999) AS CONTACT_PRIORITY,
                OTHER_COMMUNIC_NUM,
                CASE
                        WHEN NVL(CONTACT_PRIORITY,999) = 999
                             AND CONTACT_PRIORITY NOT IN (
                            1,
                            2,
                            3,
                            4,
                            5,
                            6
                        ) THEN FIRST_VALUE(OTHER_COMMUNIC_NUM) OVER(
                            PARTITION BY PAT_ID
                            ORDER BY
                                LINE ASC
                            ROWS UNBOUNDED PRECEDING
                        )
                        ELSE FIRST_VALUE(OTHER_COMMUNIC_NUM) OVER(
                            PARTITION BY PAT_ID
                            ORDER BY
                                NVL(CONTACT_PRIORITY,999) ASC
                            ROWS UNBOUNDED PRECEDING
                        )
                    END
                CELL_PHONE
            FROM
                {{ source("helix_analytics_de_proj_raw", "RAW_OTHER_COMMUNCTN") }} 
            WHERE
                OTHER_COMMUNIC_C = 1 
                AND OTHER_COMMUNIC_NUM IS NOT NULL
            ORDER BY
                2,
                3
        )
    GROUP BY
        PAT_ID,
        CELL_PHONE
    ORDER BY
        PAT_ID
)

SELECT 
    WITH_CPHONE.PAT_ID AS PAT_ID, 
    WITH_CPHONE.CELL_PHONE AS CELL_PHONE,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CLARITY_OTHER_COMMUNCTN.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    WITH_CPHONE
    JOIN (select max(LAST_MODIFIED_DATE) as LAST_MODIFIED_DATE, PAT_ID  FROM {{ source("helix_analytics_de_proj_raw", "RAW_OTHER_COMMUNCTN") }} group by PAT_ID) RAW_CLARITY_OTHER_COMMUNCTN
    ON WITH_CPHONE.PAT_ID = RAW_CLARITY_OTHER_COMMUNCTN.PAT_ID
    

{% if is_incremental() %}
    WHERE RAW_CLARITY_OTHER_COMMUNCTN.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CLARITY_OTHER_COMMUNCTN.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        