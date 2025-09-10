
--Model to load incremental data from STG_ECHO_stfstatu

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_STFSTATU',
    unique_key="dr_id",
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_echo', 'RAW_ECHO_STFSTATU'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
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


        
SELECT 
    RAW_STFSTATU.dr_id AS dr_id,
    RAW_STFSTATU.dr_no_ext AS dr_no_ext,
    RAW_STFSTATU.active123 AS active123,
    RAW_STFSTATU.staff_cd AS staff_cd,
    RAW_STFSTATU.dte AS dte,
    RAW_STFSTATU.cmt AS cmt,
    RAW_STFSTATU.cmt2 AS cmt2,
    RAW_STFSTATU.fac_cd AS fac_cd,
    RAW_STFSTATU.secnum AS secnum,
    RAW_STFSTATU.fdate AS fdate,
    RAW_STFSTATU.tdate AS tdate,
    RAW_STFSTATU.rec_date AS rec_date,
    RAW_STFSTATU.rea_date AS rea_date,
    RAW_STFSTATU.a_or_r AS a_or_r,
    RAW_STFSTATU.r_complete AS r_complete,
    RAW_STFSTATU.complete_d AS complete_d,
    RAW_STFSTATU.cmt1 AS cmt1,
    RAW_STFSTATU.pos_cd AS pos_cd,
    RAW_STFSTATU.staff_text AS staff_text,
    RAW_STFSTATU.tre AS tre,
    RAW_STFSTATU.notdate AS notdate,
    RAW_STFSTATU.inv_no AS inv_no,
    RAW_STFSTATU.amount AS amount,
    RAW_STFSTATU.duedate AS duedate,
    RAW_STFSTATU.paydate AS paydate,
    RAW_STFSTATU.paid AS paid,
    RAW_STFSTATU.note_date AS note_date,
    RAW_STFSTATU.tdu AS tdu,
    RAW_STFSTATU.udf1 AS udf1,
    RAW_STFSTATU.udf2 AS udf2,
    RAW_STFSTATU.udf3 AS udf3,
    RAW_STFSTATU.udf4 AS udf4,
    RAW_STFSTATU.udf5 AS udf5,
    RAW_STFSTATU.udf6 AS udf6,
    RAW_STFSTATU.udf1_dt AS udf1_dt,
    RAW_STFSTATU.udf2_dt AS udf2_dt,
    RAW_STFSTATU.udf3_dt AS udf3_dt,
    RAW_STFSTATU.udf4_dt AS udf4_dt,
    RAW_STFSTATU.udf5_dt AS udf5_dt,
    RAW_STFSTATU.udf6_dt AS udf6_dt,
    RAW_STFSTATU.yr_join AS yr_join,
    RAW_STFSTATU.medicare AS medicare,
    RAW_STFSTATU.medicaid AS medicaid,
    RAW_STFSTATU.cmt3 AS cmt3,
    RAW_STFSTATU.cmt4 AS cmt4,
    RAW_STFSTATU.udf7 AS udf7,
    RAW_STFSTATU.udf8 AS udf8,
    RAW_STFSTATU.udf9 AS udf9,
    RAW_STFSTATU.udf10 AS udf10,
    RAW_STFSTATU.udf11 AS udf11,
    RAW_STFSTATU.udf12 AS udf12,
    RAW_STFSTATU.udf7_dt AS udf7_dt,
    RAW_STFSTATU.udf8_dt AS udf8_dt,
    RAW_STFSTATU.term_code AS term_code,
    RAW_STFSTATU.effectdate AS effectdate,
    RAW_STFSTATU.term_date AS term_date,
    RAW_STFSTATU.renew_date AS renew_date,
    RAW_STFSTATU.pcp_spec AS pcp_spec,
    RAW_STFSTATU.lap AS lap,
    RAW_STFSTATU.pin AS pin,
    RAW_STFSTATU.grp AS grp,
    RAW_STFSTATU.link AS link,
    RAW_STFSTATU.l_secfile AS l_secfile,
    RAW_STFSTATU.AppSentDt AS AppSentDt,
    RAW_STFSTATU.ss_no AS ss_no,
    RAW_STFSTATU.Pict1 AS Pict1,
    RAW_STFSTATU.Pict2 AS Pict2,
    RAW_STFSTATU.Pict3 AS Pict3,
    RAW_STFSTATU.proc_dr_id AS proc_dr_id,
    RAW_STFSTATU.proc_result AS proc_result,
    RAW_STFSTATU.proc_reason AS proc_reason,
    RAW_STFSTATU.proc_start AS proc_start,
    RAW_STFSTATU.proc_signoff AS proc_signoff,
    RAW_STFSTATU.proc_notes AS proc_notes,
    RAW_STFSTATU.active AS active,
    RAW_STFSTATU.udf13 AS udf13,
    RAW_STFSTATU.udf14 AS udf14,
    RAW_STFSTATU.udf15 AS udf15,
    RAW_STFSTATU.udf16 AS udf16,
    RAW_STFSTATU.udf17 AS udf17,
    RAW_STFSTATU.udf18 AS udf18,
    RAW_STFSTATU.udf19 AS udf19,
    RAW_STFSTATU.udf9_dt AS udf9_dt,
    RAW_STFSTATU.udf10_dt AS udf10_dt,
    RAW_STFSTATU.udf11_dt AS udf11_dt,
    RAW_STFSTATU.udf12_dt AS udf12_dt,
    RAW_STFSTATU.udf13_dt AS udf13_dt,
    RAW_STFSTATU.udf14_dt AS udf14_dt,
    RAW_STFSTATU.udf15_dt AS udf15_dt,
    RAW_STFSTATU.l_gme_program AS l_gme_program,
    RAW_STFSTATU.l_gme_res_tab AS l_gme_res_tab,
    RAW_STFSTATU.hexcolor AS hexcolor,
    RAW_STFSTATU.l_hospital AS l_hospital,
    RAW_STFSTATU.CHPID AS CHPID,
    RAW_STFSTATU.DEPT_SECT AS DEPT_SECT,
    RAW_STFSTATU.flagProv AS flagProv,
    RAW_STFSTATU.flagNote AS flagNote,
    RAW_STFSTATU.npdbSubjID AS npdbSubjID,
    RAW_STFSTATU.PDSStartDt AS PDSStartDt,
    RAW_STFSTATU.PDSEndDt AS PDSEndDt,
    RAW_STFSTATU.PDSEnrolled AS PDSEnrolled,
    RAW_STFSTATU.ref_cnt AS ref_cnt,
    RAW_STFSTATU.last_refer AS last_refer,
    RAW_STFSTATU.consult_cnt AS consult_cnt,
    RAW_STFSTATU.last_consult AS last_consult,
    RAW_STFSTATU.notes AS notes,
    RAW_STFSTATU.udf20 AS udf20,
    RAW_STFSTATU.udf21 AS udf21,
    RAW_STFSTATU.udf16_dt AS udf16_dt,
    RAW_STFSTATU.udf22 AS udf22,
    RAW_STFSTATU.udf17_dt AS udf17_dt,
    RAW_STFSTATU.udf23 AS udf23,
    RAW_STFSTATU.udf18_dt AS udf18_dt,
    RAW_STFSTATU.udf24 AS udf24,
    RAW_STFSTATU.PEER_TMPLT AS PEER_TMPLT,
    RAW_STFSTATU.udf25 AS udf25,
    RAW_STFSTATU.CVOlink AS CVOlink,
    RAW_STFSTATU.last_rea_date AS last_rea_date,
    'ECHO' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_echo", "RAW_ECHO_STFSTATU") }} RAW_STFSTATU
    

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE lower(RAW_STFSTATU.dr_id) = lower(C.dr_id))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        