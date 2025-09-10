-- Model to load incremental data from FACT_OR_CASE_RVU
-- if value of materialized is 'table ' it will be a full load else it is 'incremental'
{{ log("Task Name.....:" ~ model.original_file_path, info=True) }}
{{ log("Target table name.....:" ~ this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_OR_CASE_RVU',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'FACT_OR_CASE'), 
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
    crvu as (
        select distinct
            oc.or_case_id as or_case_key,
            oc.native_or_case_id as native_or_case_key,
            trn.billing_transaction_id as billing_transaction_key,
            trn.native_pb_transaction_id as tx_id,
            oc.mrn,
            oc.patient_id as patient_key,
            oc.har_account_id as har_account_id,
            oc.service as surgery_service,
            oc.or_case_date as or_case_date_key,
            oc.or_case_date as case_date,
            extract(year from oc.or_case_date) as surgery_year,
            trn.billing_provider_id as billing_provider_key,
            trn.native_billing_provider_id as surgeon_id,
            trn.billing_procedure_code as cpt_code,
            trn.billing_procedure_description as cpt_desc,
            trn.rvu_work,
            trn.bill_area_id as bill_area_key,
            bg.group_description as bill_area_ctb1,
            row_number() over (
                partition by trn.native_pb_transaction_id order by oc.native_or_case_id
            ) as stsnbr,
            oc.last_modified_date
        from  {{ source("helix_analytics_de_proj_cdw", "FACT_OR_CASE") }} oc
        left join
              {{ source("helix_analytics_de_proj_cdw", "FACT_OR_PROCEDURES") }} op
            on op.native_or_case_id = oc.native_or_case_id
        inner join
             {{ source("helix_analytics_de_proj_cdw", "FACT_BILLING_TRANSACTION") }} trn
            on date(oc.or_case_date) = date(trn.service_date)
            and oc.or_patient_id = trn.native_patient_id
            and op.surgeons = trn.native_billing_provider_id
        left join
             {{ source("helix_analytics_de_proj_cdw", "DIM_BILL_AREA_GROUPER") }} bg
            on bg.bill_area_id = trn.native_bill_area_id
            and bg.grouper_name = 'Prof Services CTB Level 1'
        left join
            {{ source("helix_analytics_de_proj_cdw", "DIM_DEPARTMENT") }}  dep
            on dep.department_id_sk = trn.native_department_id
        where
            extract(year from oc.or_case_date) > 2016
            and trn.rvu_work is not null
            and trn.detail_type in (1, 10)
            and oc.or_procedure_not_perf_id = -1
    ),
    crvu2 as (
        select
            or_case_key,
            native_or_case_key,
            billing_transaction_key,
            crvu.tx_id,
            mrn,
            patient_key,
            surgery_service,
            or_case_date_key,
            surgery_year,
            billing_provider_key,
            surgeon_id,
            cpt_code,
            cpt_desc,
            bill_area_key,
            bill_area_ctb1,
            sum(crvu.rvu_work) as wrvu,
            row_number() over (
                partition by native_or_case_key order by crvu.tx_id
            ) as scnbr,
            row_number() over (
                partition by native_or_case_key, bill_area_ctb1 order by crvu.tx_id
            ) as banbr,
            last_modified_date
        from crvu
        inner join
            (
                select distinct
                    trn.native_pb_transaction_id, sum(trn.charge_amount) as chgamount
                from helix_db_cdw_dev.cdw_clinical.fact_billing_transaction trn
                where detail_type in (1, 10)
                group by trn.native_pb_transaction_id
                having sum(trn.charge_amount) <> 0
            ) trn
            on trn.native_pb_transaction_id = crvu.tx_id
        where stsnbr = 1
        group by
            or_case_key,
            native_or_case_key,
            billing_transaction_key,
            crvu.tx_id,
            mrn,
            patient_key,
            surgery_service,
            or_case_date_key,
            surgery_year,
            billing_provider_key,
            surgeon_id,
            cpt_code,
            cpt_desc,
            bill_area_key,
            bill_area_ctb1,
            last_modified_date

        having sum(rvu_work) > 0
    )
select
    or_case_key as OR_CASE_ID,
    native_or_case_key as NATIVE_OR_CASE_ID,
    billing_transaction_key as BILLING_TRANSACTION_ID,
    tx_id as TRANSACTION_ID,
    mrn as MRN,
    patient_key as PATIENT_ID,
    surgery_service as SURGERY_SERVICE,
    or_case_date_key as OR_CASE_DATE,
    surgery_year as SURGERY_YEAR,
    billing_provider_key as BILLING_PROVIDER_ID,
    surgeon_id as SURGEON_ID,
    cpt_code as CPT_CODE,
    cpt_desc as CPT_DESCRIPTION,
    bill_area_key as BILL_AREA_KEY,
    bill_area_ctb1 as BILL_AREA_CTB1,
    wrvu as WORK_RELATIVE_VALUE_UNIT,
    case when scnbr = 1 then 1 else 0 end as case_count,
    case when banbr = 1 then 1 else 0 end as ba_count,
    last_modified_date,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var("batch_name"), var("job_name")) }}
from crvu2

{% if is_incremental() %}
    where
        crvu2.last_modified_date
        > (select coalesce(max(last_modified_date), '1900-01-01') from {{ this }})
        and {{ get_restartability_code(var("batch_name"), var("job_name")) }}
{% endif %}
