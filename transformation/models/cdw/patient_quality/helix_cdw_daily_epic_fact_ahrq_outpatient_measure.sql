
--Model to load incremental data from FACT_AHRQ_OUTPATIENT_MEASURE

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AHRQ_OUTPATIENT_MEASURE',
    unique_key='OP_QUALITY_MEASURE_ID_SK',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_proj_stg', 'STG_AHRQ_OUTPATIENT_MEASURE'),
			this,
			var('batch_name'),
			model.original_file_path,
			''
		)}}","{{ set_query_tagging() }}",

        "DELETE from {{this}} WHERE DISCHARGE_DATE >= ( select MIN(DISCHARGE_DATE) AS MIN_DISCH_DT_DEL

        FROM  {{ ref('helix_stg_monthly_premier_stg_core_patient_element') }}  )

        AND DISCHARGE_DATE <= (select LAST_DAY(MAX(DISCHARGE_DATE)) AS MAX_DISCH_DT_DEL

        FROM  {{ ref('helix_stg_monthly_premier_stg_core_patient_element') }}  )" ],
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
    (SELECT CASE 
        WHEN MAX(OP_QUALITY_MEASURE_ID_SK) IS NULL THEN 1 
        ELSE MAX(OP_QUALITY_MEASURE_ID_SK) + 1 
        END AS OP_QUALITY_MEASURE_ID_SK FROM {{this}}) AS OP_QUALITY_MEASURE_ID_SK,
    STG_AHRQ_OUTPATIENT_MEASURE.FACILITY_ID AS FACILITY_ID,
    CAST(STG_AHRQ_OUTPATIENT_MEASURE.PATIENT_ID AS VARCHAR) AS PATIENT_ID,
    STG_AHRQ_OUTPATIENT_MEASURE.DISCHARGE_DATE AS DISCHARGE_DATE,
    STG_AHRQ_OUTPATIENT_MEASURE.I_O_FLAG AS IN_OUT_FLAG,
    STG_AHRQ_OUTPATIENT_MEASURE.ADMIT_DATE AS ADMIT_DATE,
    CAST(STG_AHRQ_OUTPATIENT_MEASURE.MEDICAL_RECORD AS VARCHAR) AS MRN,
    STG_AHRQ_OUTPATIENT_MEASURE.QMR_MEASURE_CODE AS QMR_MEASURE_CODE,
    STG_AHRQ_OUTPATIENT_MEASURE.PAT_MEASURE_DEN AS PATIENT_MEASURE_DENOMINATOR,
    STG_AHRQ_OUTPATIENT_MEASURE.PAT_MEASURE_NUM AS PATIENT_MEASURE_NUMERATOR,
    STG_AHRQ_OUTPATIENT_MEASURE.PAT_MEASURE_REASON AS PATIENT_MEASURE_REASON,
    STG_AHRQ_OUTPATIENT_MEASURE.PAT_MEASURE_VALUE AS PATIENT_MEASURE_VALUE,
    STG_AHRQ_OUTPATIENT_MEASURE.PAT_MEASURE_MINS AS PATIENT_MEASURE_MINUTES,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_ahrq_outpatient_measure') }} STG_AHRQ_OUTPATIENT_MEASURE

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	
