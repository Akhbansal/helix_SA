-- Model to load incremental data to STG_CLINICAL_INPATIENT_ICD10SX
-- if value of materialized is 'table ' it will be a full load else it is 'incremental'
{{ log("Task Name..... :" ~ model.original_file_path, info=True) }}
{{ log("Target table name..... :" ~ this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLINICAL_INPATIENT_ICD10SX',
    unique_key=['ICD10_SX_POS','NATIVE_INPATIENT_ID','ICD10_SX_ID','ICD10_SX_CODE'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PAT_ENC_HSP'),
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

with
    with_enc1 as (
        select  /* + PARALLEL(enc1,8) */
            enc1.pat_enc_csn_id,
            enc1.hsp_account_id,
            enc1.inp_adm_event_id,
            enc1.adt_patient_stat_c,
            enc1.last_modified_date
        from {{ source("helix_analytics_de_proj_raw", "RAW_PAT_ENC_HSP") }} enc1
        where
            enc1.adt_patient_stat_c <> 6
            and (
                enc1.hosp_disch_time is null
                or enc1.hosp_disch_time
                >= to_date('01/30/2016 00:00:00', 'mm/dd/yyyy hh24:mi:ss')
            )
            and enc1.inp_adm_date is not null
            and enc1.hosp_admsn_time is not null
    ),


    jnr_cte as (
        select  
            distinct
            pxl.hsp_account_id,
            pxl.line,
            pxl.final_icd_px_id,
            px.ref_bill_code as px_code,
            pxl.proc_date as proceduredate,
            pxl.proc_perf_prov_id,
            nvl(
                nvl(hsp.init_coding_date, coding_datetime), hsp.record_create_date
            ) as sourcedate,
            to_char(to_number(with_enc1.pat_enc_csn_id)) as pat_enc_csn_id,
            to_char(to_number(pxl.hsp_account_id)) as nativeacctnumid,
            to_char(to_number(with_enc1.pat_enc_csn_id)) as nativeencounterid,
            to_char(to_number(with_enc1.pat_enc_csn_id)) as nativeinpatientid,
            pxl.proc_perf_prov_id as nativeproviderid,
            px.ref_bill_code as icd10sxcode,
            pxl.line as icd10sxpos,
            pxl.final_icd_px_id as nativeicd10sxid,
            with_enc1.last_modified_date
        from
            {{ source("helix_analytics_de_proj_raw", "RAW_HSP_ACCT_PX_LIST") }} pxl
        join  {{ source("helix_analytics_de_proj_raw", "RAW_HSP_ACCOUNT") }} hsp
        on hsp.hsp_account_id = pxl.hsp_account_id
        left join  {{ source("helix_analytics_de_proj_raw", "RAW_CL_ICD_PX") }} px
        on px.icd_px_id = pxl.final_icd_px_id
        left join with_enc1 on with_enc1.hsp_account_id = pxl.hsp_account_id
        join  {{ source("helix_analytics_de_proj_raw", "RAW_CLARITY_ADT") }} adt_adm
        on adt_adm.pat_enc_csn_id = with_enc1.pat_enc_csn_id
           and adt_adm.delete_time is null
           and with_enc1.inp_adm_event_id = adt_adm.event_id
        where hsp.acct_basecls_ha_c = 1
    ),
    final_query as (
        select distinct
            helix_db_stg_dev.stg_clinical.seq_icd10dxid.nextval as INPATIENT_ICD10_SX_ID,  -- UNIQUE KEY
            inp.inpatient_id_sk as INPATIENT_ID,
            jnr.icd10sxpos as ICD10_SX_POS,
            jnr.nativeinpatientid as NATIVE_INPATIENT_ID,
            icd10sx_lkp.icd10_sx_id as ICD10_SX_ID,
            jnr.nativeicd10sxid as NATIVE_ICD10SX_ID,
            jnr.icd10sxcode as ICD10_SX_CODE,
            proceduredate as PROCEDURE_DATE,
            xwalkprov.provider_id as PROVIDER_ID,
            jnr.nativeproviderid as NATIVE_PROVIDER_ID,
            null as  ANESTHESIA_ID,
            null as  NATIVE_ANESTHESIA_ID,
            null as  TISSUE_ID,
            null as  NATIVE_TISSUE_ID,
            jnr.sourcedate as SOURCE_DATE,
            jnr.nativeacctnumid as NATIVE_ACCT_NUM_ID,
            'EPIC' as  DATA_SOURCE_NAME,
            jnr.last_modified_date as LAST_MODIFIED_DATE,
            {{ get_ts_usr_acname(var("batch_name"), var("job_name")) }}
        from jnr_cte jnr
        left join  {{ source("helix_analytics_de_proj_cdw", "DIM_EPIC_PROVIDERS") }} xwalkprov
            on jnr.nativeproviderid = xwalkprov.native_provider_id
        left join  {{ source("helix_analytics_de_proj_cdw", "FACT_INPATIENT_ENCOUNTER") }} inp
            on jnr.nativeencounterid = inp.native_inpatient_id
        left join  {{ source("helix_analytics_de_proj_cdw", "DIM_ICD10SX") }} icd10sx_lkp
            on jnr.icd10sxcode = icd10sx_lkp.icd10_sx_code
        where icd10_sx_id is not null
    )
select *
from final_query

{% if is_incremental() %}
    where
        final_query.last_modified_date > (
            select
                coalesce(
                    max(stg_clinical_inpatient_icd10sx.last_modified_date), '1900-01-01'
                )
            from {{ this }}
        )
        and {{ get_restartability_code(var("batch_name"), var("job_name")) }}
{% endif %}
