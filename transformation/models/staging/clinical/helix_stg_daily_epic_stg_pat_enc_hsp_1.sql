--Model to load incremental data from STG_PAT_ENC_HSP_1

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_PAT_ENC_HSP_1',
    unique_key='NativeInpatientEncounterTypeID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_stg', 'STG_PAT_ENC_HSP_2'), 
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
WITH cte AS (
select   
NativeInpatientID,
ROW_NUMBER() OVER (PARTITION BY NativeInpatientID ORDER BY NativeInpatientID) AS row_num,
MRN,
NativePatientID,
NativeAcctNumID,
Admitted,
Discharged,
LOS,
NativeDRGID,
NativeServiceID,
NativeFacilityID,
NativeDispositionID,
Age,
BIRTH_DATE,
NativeInsuranceID,
NativePayorID,
NativeAdmitAttendID,
NativeAdmitSourceID,
NativeAttendID,
NativeDischNSID,
NativeAdmitPriorityID,
NativeAdmitServiceID,
NativeAdmitNSID,
NativeInpatientEncounterTypeID,
NativeAcctSubTypeID,
CHIEF_COMPLAINT_C,
ENC_REASON_ID,
ChiefComplaint,
BirthWeight,
NativeAdmitFaciity,
ADM_SRC_POS_ID,
DIS_DEST_POS_ID,
coverage_id,
PRIMARY_TEAM_ID,
NATIVE_ACUITY_LEVEL_ID,
'EPIC' AS DATA_SOURCE_NAME,
LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

from
--stg_pat_enc_hsp_2 starts
{{ ref('helix_stg_daily_epic_stg_pat_enc_hsp_2') }} STG_PAT_ENC_HSP_2
--stg_pat_enc_hsp_2 ends

UNION 

select   
NativeInpatientID,
ROW_NUMBER() OVER (PARTITION BY NativeInpatientID ORDER BY NativeInpatientID) AS row_num,
MRN,
NativePatientID,
NativeAcctNumID,
Admitted,
Discharged,
LOS,
NativeDRGID,
NativeServiceID,
NativeFacilityID,
NativeDispositionID,
Age,
BIRTH_DATE,
NativeInsuranceID,
NativePayorID,
NativeAdmitAttendID,
NativeAdmitSourceID,
NativeAttendID,
NativeDischNSID,
NativeAdmitPriorityID,
NativeAdmitServiceID,
NativeAdmitNSID,
NativeInpatientEncounterTypeID,
NativeAcctSubTypeID,
CHIEF_COMPLAINT_C,
ENC_REASON_ID,
ChiefComplaint,
BirthWeight,
NativeAdmitFaciity,
ADM_SRC_POS_ID,
DIS_DEST_POS_ID,
coverage_id,
PRIMARY_TEAM_ID,
NATIVE_ACUITY_LEVEL_ID,
'EPIC' AS DATA_SOURCE_NAME,
LAST_MODIFIED_DATE,
{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}

FROM
--stg_pat_enc_hsp_3 starts
{{ ref('helix_stg_daily_epic_stg_pat_enc_hsp_3') }} STG_PAT_ENC_HSP_3
--stg_pat_enc_hsp_3 ends
)

SELECT * FROM cte
where row_num = 1
{% if is_incremental() %}
    AND cte.LAST_MODIFIED_DATE > (select COALESCE(max(STG_PAT_ENC_HSP_1.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}
