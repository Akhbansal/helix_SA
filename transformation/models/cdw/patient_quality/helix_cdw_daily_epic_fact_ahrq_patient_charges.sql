
--Model to load incremental data from FACT_AHRQ_PATIENT_CHARGES

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_AHRQ_PATIENT_CHARGES',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_proj_stg', 'STG_AHRQ_PATIENT_CHARGES'),
			this,
			var('batch_name'),
			model.original_file_path,
			var('where_clause_source_col_name')
		)}}","{{ set_query_tagging() }}",
        "DELETE from {{this}} WHERE DISCHARGE_DATE >= ( select MIN(DISCHARGE_DATE) AS MIN_DISCH_DT_DEL
        FROM  {{ ref('helix_stg_monthly_premier_stg_core_patient_element') }}  )
        AND DISCHARGE_DATE <= (select LAST_DAY(MAX(DISCHARGE_DATE)) AS MAX_DISCH_DT_DEL 
        FROM  {{ ref('helix_stg_monthly_premier_stg_core_patient_element') }}  )"],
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
        WHEN MAX(HSP_ACQUIRED_CONDITIONS_ID_SK) IS NULL THEN 1 
        ELSE MAX(HSP_ACQUIRED_CONDITIONS_ID_SK) + 1 
        END AS HSP_ACQUIRED_CONDITIONS_ID_SK FROM {{this}}) AS HSP_ACQUIRED_CONDITIONS_ID_SK,
    STG_AHRQ_PATIENT_CHARGES.ADMIT_DATE AS ADMIT_DATE,
    STG_AHRQ_PATIENT_CHARGES.CSA_HAC_KEY AS CSA_HAC_ID,
    STG_AHRQ_PATIENT_CHARGES.PAT_COUNT_HAI_POST_ADM AS PATIENT_COUNT_HAI_POST_ADMIT,
    STG_AHRQ_PATIENT_CHARGES.TOTAL_CHARGES_HAI_POST_ADM AS TOTAL_CHARGES_HAI_POST_ADMIT,
    STG_AHRQ_PATIENT_CHARGES.TOTAL_COST_HAI_POST_ADM AS TOTAL_COST_HAI_POST_ADMIT,
    STG_AHRQ_PATIENT_CHARGES.PAT_COUNT_HAI_PRE_ADM AS PATIENT_COUNT_HAI_PRE_ADMIT,
    STG_AHRQ_PATIENT_CHARGES.TOTAL_CHARGES_HAI_PRE_ADM AS TOTAL_CHARGES_HAI_PRE_ADMIT,
    STG_AHRQ_PATIENT_CHARGES.TOTAL_COST_HAI_PRE_ADM AS TOTAL_COST_HAI_PRE_ADMIT,
    STG_AHRQ_PATIENT_CHARGES.HAC_MEDICARE_EST_CHARGES AS HAC_MEDICARE_ESTIMATED_CHARGES,
    STG_AHRQ_PATIENT_CHARGES.INDEX_COMP_IND AS INDEX_COMPONENT_INDICATOR,
    STG_AHRQ_PATIENT_CHARGES.READMIT_COMP_IND AS READMIT_COMP_INDICATOR,
    STG_AHRQ_PATIENT_CHARGES.FACILITY_ID AS FACILITY_ID,
    STG_AHRQ_PATIENT_CHARGES.PATIENT_ENC_ID AS PATIENT_ENCOUNTER_ID,
    STG_AHRQ_PATIENT_CHARGES.DISCHARGE_DATE AS DISCHARGE_DATE,
    STG_AHRQ_PATIENT_CHARGES.I_O_FLAG AS IN_OUT_FLAG,
    STG_AHRQ_PATIENT_CHARGES.MEDICAL_RECORD AS MRN,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ ref('helix_stg_daily_epic_stg_ahrq_patient_charges') }} STG_AHRQ_PATIENT_CHARGES

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}	

