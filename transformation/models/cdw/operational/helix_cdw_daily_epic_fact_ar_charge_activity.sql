-- Model to load incremental data from FACT_PRE_AR_CHARGE_ACTIVITY
-- if value of materialized is 'table ' it will be a full load else it is 'incremental'
{{ log("Task Name..... :" ~ model.original_file_path, info=True) }}
{{ log("Target table name..... :" ~ this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_PRE_AR_CHARGE_ACTIVITY',
    unique_key=['PRE_AR_CHARGE_ACTIVITY_KEY', 'NATIVE_TAR_ID', 'NATIVE_SOURCE_ID'],
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_PRE_AR_CHG_HX'),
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
    cte1 as (
        select a.*, b.name as rule_kind_name
        from  {{source('helix_analytics_de_proj_raw','RAW_CHG_REVIEW_WQ_RULE')}} a
        left join
            {{source('helix_analytics_de_proj_raw_bkp','RAW_ZC_RULE_KIND_TMP')}} b
            on a.rule_kind_c = b.rule_kind_c
    ),
    cte2 as (
        select
            chg_hx.tar_id as native_tar_id,
            chg_hx.charge_hx_line,
            chg_hx.activity_c as activity_code,
            act.name as activity_name,
            chg_hx.activity_date,
            chg_hx.activity_exit_dt as activity_exit_date,
            chg_hx.activity_timestamp,
            chg_hx.user_id as native_user_id,
            chg_hx.workqueue_id as native_workqueue_id,
            chg_hx.transfer_from_wq_id as native_transfer_from_wq_id,
            chg_hx.transfer_to_wq_id as native_transfer_to_wq_id,
            chg_hx.rule_id as native_rule_id,
            chg_hx.user_comment,
            chg_hx.deletion_reason_c as deletion_reason_code,
            del.name as deletion_reason_name,
            chg_hx.exit_user_id as native_exit_user_id,
            chg_hx.exit_timestamp as native_exit_timestamp,
            chg_hx.exit_activity_c as exit_activity_code,
            rev.name as exit_activity_name,
            chg_hx.skipitem_reason_c as skipitem_reason_code,
            skip.name as skipitem_reason_name,
            chg_hx.defer_reason_c as defer_reason_code,
            tick.name as defer_reason_name,
            chg_hx.defer_until_dttm,
            chg_hx.transfer_reason_c as transfer_reason_code,
            tran.name as transfer_reason_name,
            wq.rule_kind_c as rule_kind_code,
            wq.rule_kind_name as rule_kind_name,
            chg_hx.last_modified_date
        from  -- helix_db_stg_dev.stg_clinical.stg_pre_ar_chg_hx 

            {{ source("helix_analytics_de_proj_raw", "RAW_PRE_AR_CHG_HX") }} chg_hx
        left join
            {{ source("helix_analytics_de_proj_raw", "RAW_ZC_CHG_REVIEW_ACT") }}  act
            on act.chg_review_act_c = chg_hx.activity_c
        left join
            {{ source("helix_analytics_de_proj_raw", "RAW_ZC_DELETE_REASON") }} del
            on del.delete_reason_c = chg_hx.deletion_reason_c
        left join
            {{ source("helix_analytics_de_proj_raw", "RAW_ZC_CHG_REVIEW_ACT") }} rev
            on rev.chg_review_act_c = chg_hx.exit_activity_c
        left join
            {{ source("helix_analytics_de_proj_raw", "RAW_ZC_SKIP_REASON") }} skip
            on skip.skip_reason_c = chg_hx.skipitem_reason_c
        left join
            {{source('helix_analytics_de_proj_raw_bkp','RAW_ZC_TRANSFER_REASON_TEMP')}} tran
            on tran.transfer_reason_c = chg_hx.transfer_reason_c
        left join
            {{source('helix_analytics_de_proj_raw_bkp','RAW_ZC_TICKLER_REASON_TEMP')}} tick
            on tick.tickler_reason_c = chg_hx.defer_reason_c
        left join
            cte1 wq
            on wq.chg_rev_wq_id = chg_hx.workqueue_id
            and chg_hx.rule_id = wq.chg_rev_rule_id
    ),
    final as (
        select
            act.native_tar_id,
            act.activity_code,
            act.activity_name,
            act.activity_date,
            act.activity_exit_date,
            act.activity_timestamp,
            act.native_user_id,
            lkpusr.user_id,  -- AS USER_KEY,
            act.native_workqueue_id,
            dim_wq.work_queue_id_sk as workqueue_key,
            act.native_transfer_from_wq_id,
            dim_wq_1.work_queue_id_sk as transfer_from_wq_key,
            act.native_transfer_to_wq_id,
            dim_wq_2.work_queue_id_sk as transfer_to_wq_key,
            act.native_rule_id,
            dim_rl.charge_rule_id as rule_key,
            act.user_comment,
            act.deletion_reason_code,
            act.deletion_reason_name,
            act.native_exit_timestamp,
            act.native_exit_user_id,
            lkpusr_1.user_id as exit_user_key,
            act.exit_activity_code,
            act.exit_activity_name,
            act.skipitem_reason_code,
            act.skipitem_reason_name,
            act.defer_reason_code,
            act.defer_reason_name,
            act.defer_until_dttm,
            act.transfer_reason_code,
            act.transfer_reason_name,
            (act.native_tar_id || '-' || act.charge_hx_line) as native_source_id,
            act.rule_kind_code,
            act.rule_kind_name,
            coalesce(act.charge_hx_line, 0) as charge_hx_line,
            act.last_modified_date
        from cte2 act
        left join
            {{ source("helix_analytics_de_proj_cdw", "DIM_USER") }} lkpusr
            on lkpusr.native_user_id = act.native_user_id
        left join
            {{ source("helix_analytics_de_proj_cdw", "DIM_BILLING_WORK_QUEUE") }} dim_wq
            on dim_wq.native_work_queue_id = act.native_workqueue_id
        left join
            {{ source("helix_analytics_de_proj_cdw", "DIM_BILLING_WORK_QUEUE") }} dim_wq_1
            on dim_wq_1.native_work_queue_id = act.native_transfer_from_wq_id
        left join
            {{ source("helix_analytics_de_proj_cdw", "DIM_BILLING_WORK_QUEUE") }} dim_wq_2
            on dim_wq_2.native_work_queue_id = act.native_transfer_to_wq_id
        left join
            {{ source("helix_analytics_de_proj_cdw", "DIM_BILLING_CHARGE_RULE") }} dim_rl
            on dim_rl.native_charge_rule_id = act.native_rule_id
        left join
            {{ source("helix_analytics_de_proj_cdw", "DIM_USER") }} lkpusr_1
            on lkpusr_1.native_user_id = act.native_exit_user_id
    )

select
    HELIX_DB_CDW_DEV.CDW_CLINICAL.FACT_PRE_AR_CHARGE_ACTIVITY_SEQ.NEXTVAL as pre_ar_charge_activity_key,
    cte.native_tar_id as native_tar_id,
    cte.activity_code as activity_code,
    cte.activity_name as activity_description,
    cte.activity_date as activity_date,
    cte.activity_exit_date as activity_exit_date,
    cte.activity_timestamp as activity_timestamp,
    cte.native_user_id as native_user_id,
    cte.user_id as user_id,
    cte.native_workqueue_id as native_workqueue_id,
    cte.workqueue_key as workqueue_id,
    cte.native_transfer_from_wq_id as native_transfer_from_wq_id,
    cte.transfer_from_wq_key as transfer_from_wq_id,
    cte.native_transfer_to_wq_id as native_transfer_to_wq_id,
    cte.transfer_to_wq_key as transfer_to_wq_id,
    cte.native_rule_id as native_rule_id,
    cte.rule_key as rule_key,
    cte.user_comment as user_comment,
    cte.deletion_reason_code as deletion_reason_code,
    cte.deletion_reason_name as deletion_reason_description,
    cte.native_exit_timestamp as native_exit_timestamp,
    cte.native_exit_user_id as native_exit_user_id,
    cte.exit_user_key as exit_user_id,
    cte.exit_activity_code as exit_activity_code,
    cte.exit_activity_name as exit_activity_description,
    cte.skipitem_reason_code as skip_item_reason_code,
    cte.skipitem_reason_name as skip_item_reason_description,
    cte.defer_reason_code as defer_reason_code,
    cte.defer_reason_name as defer_reason_description,
    cte.defer_until_dttm as defer_until_datetime,
    cte.transfer_reason_code as transfer_reason_code,
    cte.transfer_reason_name as transfer_reason_description,
    cte.native_source_id as native_source_id,
    cte.rule_kind_code as rule_type_code,
    ifnull(rule_kind_name, 'BLANK') as rule_type_description,
    1 as charge_count,
    'EPIC' as data_source_name,
    cte.charge_hx_line as activity_line,
    cte.last_modified_date as last_modified_date,
    {{ get_ts_usr_acname(var("batch_name"), var("job_name")) }}
from final cte

{% if is_incremental() %}
    where
        cte.last_modified_date
        > (select coalesce(max(last_modified_date), '1900-01-01') from {{ this }})
        and {{ get_restartability_code(var("batch_name"), var("job_name")) }}
{% endif %}
