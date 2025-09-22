
--Model to load incremental data from STG_CLARITY_PG_SURVEY_TEMP

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_PG_SURVEY_TEMP',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_ganey', 'RAW_PG_PATIENT_LEVEL_DATA'), 
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","TRUNCATE TABLE {{this}}","{{ set_query_tagging() }}"],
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

With CTE as (
   
with survey_temp
as
(
select patientleveldata_survey_id as survey_id, max(patient_level_data_key) as patient_level_data_key 
from {{ source("helix_analytics_de_proj_raw_ganey","RAW_PG_PATIENT_LEVEL_DATA") }} PG_PATIENT_LEVEL_DATA
group by patientleveldata_survey_id
),

survey_lnk as
(
select * from 
(select p.patient_level_data_key,survey_id, p.patientleveldata_disdate as dis_date,p.patientleveldata_service, p.patientleveldata_recdate,PATIENTLEVELDATA_DEMOGRAPHICS_VALUE,PATIENTLEVELDATA_DEMOGRAPHICS_VARNAME
  from  {{ source("helix_analytics_de_proj_raw_ganey","RAW_PG_RESPONSE_DEMOGRAPHICS") }} d
join {{ source("helix_analytics_de_proj_raw_ganey","RAW_PG_PATIENT_LEVEL_DATA") }} p 
on p.patientleveldata_survey_id = d.survey_id )
PIVOT
(
MAX(PATIENTLEVELDATA_DEMOGRAPHICS_VALUE)
FOR PATIENTLEVELDATA_DEMOGRAPHICS_VARNAME IN (
'ITACCTNO',
'ITENCNO',
'ITMEDREC')
)
),
 INPAT AS (
  SELECT
    native_inpatient_id,NATIVE_ACCOUNT_NUMBER_ID,discharged,patient_id,mother_mrn,inpatient_id_SK,
    MIN(INPATIENT_ID_SK) OVER (PARTITION BY native_inpatient_id) AS enc_inpatientid,
    MIN(INPATIENT_ID_SK) OVER (PARTITION BY NATIVE_ACCOUNT_NUMBER_ID) AS acct_inpatientid,
	COUNT(DISTINCT native_inpatient_id) OVER (PARTITION BY NATIVE_ACCOUNT_NUMBER_ID) AS ip_count
  FROM  {{ source('helix_analytics_de_proj_cdw', 'FACT_INPATIENT_ENCOUNTER') }}
)

select a.patient_level_data_key,a.survey_id,a.dis_date,a.acctno||'-'||to_char(NVL(ip_ACCT.IP_COUNT,0)) as acctno,a.encno, a.mrn as medrec,
p.patient_id_sk as EDW_PATIENTID, ip_enc.patient_id as EDW_ENC_PATIENTID, ip_acct.patient_id as EDW_ACCT_PATIENTID,
ip_enc.MOTHER_MRN as EDW_ENC_MRN, ip_acct.MOTHER_MRN as EDW_ACCT_MRN,ip_enc.inpatient_id_SK as EDW_ENC_INPATIENTID
, ip_acct.inpatient_id_SK as EDW_ACCT_INPATIENTID,
ip_enc.discharged as EDW_ENC_DIS_DATE, ip_acct.discharged as EDW_ACCT_DIS_DATE,a.service as survey_service,
a.rec_date as REC_DATE
from
(select 0 as patient_level_data_key, 0 as survey_id,
 '0' as dis_date,'na' as service, '0' as rec_date, '0' as acctno, '0' as encno, '0' as mrn
from dual
union
select * from survey_lnk
) a
join survey_temp on 
survey_temp.survey_id = a.survey_id
left join {{ source('helix_analytics_de_proj_cdw', 'DIM_PATIENT') }} p on p.mrn = a.mrn
LEFT JOIN INPAT ip_enc
  ON ip_enc.native_inpatient_id = a.encno
LEFT JOIN INPAT ip_acct
  ON ip_acct.NATIVE_ACCOUNT_NUMBER_ID = a.acctno 
where a.survey_id != 0
)

        
SELECT 
    CTE.PATIENT_LEVEL_DATA_KEY AS PATIENT_LEVEL_DATA_KEY,
    CTE.SURVEY_ID AS SURVEY_ID,
    CTE.DIS_DATE AS DIS_DATE,
    CTE.ACCTNO AS ACCTNO,
    CTE.ENCNO AS ENCNO,
    CTE.MEDREC AS MEDREC,
    CTE.EDW_PATIENTID AS EDW_PATIENTID,
    CTE.EDW_ENC_PATIENTID AS EDW_ENC_PATIENTID,
    CTE.EDW_ACCT_PATIENTID AS EDW_ACCT_PATIENTID,
    CTE.EDW_ENC_MRN AS EDW_ENC_MRN,
    CTE.EDW_ACCT_MRN AS EDW_ACCT_MRN,
    CTE.EDW_ENC_INPATIENTID AS EDW_ENC_INPATIENTID,
    CTE.EDW_ACCT_INPATIENTID AS EDW_ACCT_INPATIENTID,
    CTE.EDW_ENC_DIS_DATE AS EDW_ENC_DIS_DATE,
    CTE.EDW_ACCT_DIS_DATE AS EDW_ACCT_DIS_DATE,
    CTE.SURVEY_SERVICE AS SURVEY_SERVICE,
    CTE.REC_DATE AS REC_DATE,
    'EPIC' AS DATA_SOURCE_NAME,
    SYSDATE() AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
     CTE

{% if is_incremental() %}
    WHERE  {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        