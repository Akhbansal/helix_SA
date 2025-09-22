-- TRunc & Reload
--Model to load incremental data from STG_AHRQ_PATIENT_SAFETY_INDICATORS90

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PREM_FACILITY_DEMOGRAPHIC',
    unique_key=[],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_premier_proj_raw', 'RAW_PREM_FACILITY_DEMOGRAPHIC'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name'),'SOURCE_LAST_MODIFIED_UTC'
    )}}","truncate table  IF EXISTS {{this}} ","{{ set_query_tagging() }}"],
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
FAC_DEMOGRAPHC.acute_beds	AS	acute_beds	,
FAC_DEMOGRAPHC.aha_number	AS	aha_number	,
FAC_DEMOGRAPHC.beds	AS	beds	,
FAC_DEMOGRAPHC.burn_center	AS	burn_center	,
FAC_DEMOGRAPHC.cmi	AS	cmi	,
FAC_DEMOGRAPHC.cost_type	AS	cost_type	,
FAC_DEMOGRAPHC.cost_type_desc	AS	cost_type_desc	,
FAC_DEMOGRAPHC.facility_id	AS	facility_id	,
NULL AS FACILITY_DEMOGRAPHIC_ID_SK,
FAC_DEMOGRAPHC.high_managed_care	AS 	high_managed_care	,
FAC_DEMOGRAPHC.high_medicare	AS 	high_medicare	,
FAC_DEMOGRAPHC.hr_neonatal_care	AS 	hr_neonatal_care	,
FAC_DEMOGRAPHC.maj_cardiac_surgery	AS 	maj_cardiac_surgery	,
FAC_DEMOGRAPHC.maj_organ_transplant	AS 	maj_organ_transplant	,
FAC_DEMOGRAPHC.outpatient_care	AS 	outpatient_care	,
FAC_DEMOGRAPHC.pct_managed_care	AS 	pct_managed_care	,
FAC_DEMOGRAPHC.pct_medicare	AS 	pct_medicare	,
FAC_DEMOGRAPHC.provider_address	AS 	provider_address	,
FAC_DEMOGRAPHC.provider_area	AS 	provider_area	,
FAC_DEMOGRAPHC.provider_area_desc	AS 	provider_area_desc	,
FAC_DEMOGRAPHC.provider_city	AS 	provider_city	,
FAC_DEMOGRAPHC.provider_city_first_letter	AS 	provider_city_first_letter	,
FAC_DEMOGRAPHC.provider_mail_zip	AS 	provider_mail_zip	,
FAC_DEMOGRAPHC.provider_name	AS 	provider_name	,
FAC_DEMOGRAPHC.provider_region	AS 	provider_region	,
FAC_DEMOGRAPHC.provider_region_desc	AS 	provider_region_desc	,
FAC_DEMOGRAPHC.provider_state	AS 	provider_state	,
FAC_DEMOGRAPHC.provider_state_name	AS 	provider_state_name	,
FAC_DEMOGRAPHC.psych_beds	AS 	psych_beds	,
FAC_DEMOGRAPHC.residency_prg	AS 	residency_prg	,
FAC_DEMOGRAPHC.sub_acute_beds	AS 	sub_acute_beds	,
FAC_DEMOGRAPHC.teaching	AS 	teaching	,
FAC_DEMOGRAPHC.total_beds	AS 	total_beds	,
FAC_DEMOGRAPHC.urban_rural	AS 	urban_rural	,
{{ dbt_utils.generate_surrogate_key(['PROVIDER_NAME','BEDS','COST_TYPE','PROVIDER_ADDRESS','PROVIDER_CITY','PROVIDER_STATE','PROVIDER_MAIL_ZIP','RESIDENCY_PRG','URBAN_RURAL','AHA_NUMBER','COST_TYPE_DESC','PROVIDER_STATE_NAME','PROVIDER_AREA','PROVIDER_AREA_DESC','PROVIDER_REGION','PROVIDER_REGION_DESC','TEACHING','CMI','TOTAL_BEDS','ACUTE_BEDS','SUB_ACUTE_BEDS','PSYCH_BEDS','PCT_MEDICARE','PCT_MANAGED_CARE','PROVIDER_CITY_FIRST_LETTER','BURN_CENTER','HR_NEONATAL_CARE','MAJ_CARDIAC_SURGERY','MAJ_ORGAN_TRANSPLANT','HIGH_MANAGED_CARE','HIGH_MEDICARE','OUTPATIENT_CARE']) }}
                            AS CHECKSUM_HASH_KEY,

    'PREMIER' AS DATA_SOURCE_NAME,
    FAC_DEMOGRAPHC.SOURCE_LAST_MODIFIED_UTC AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM
    {{ source("helix_analytics_de_premier_proj_raw", "RAW_PREM_FACILITY_DEMOGRAPHIC") }} FAC_DEMOGRAPHC
    

{% if is_incremental() %}
    -- WHERE AHRQ_PATIENT_SAFETY_INDICATOR90.LAST_MODIFIED_DATE > (select COALESCE(max(AHRQ_PATIENT_SAFETY_INDICATORS90.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    WHERE {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        