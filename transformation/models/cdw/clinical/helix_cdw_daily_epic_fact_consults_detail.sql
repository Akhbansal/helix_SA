--Model to load incremental data from FACT_COSNULTS_DETAIL

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_CONSULTS_DETAIL',
    unique_key= '',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw', 'RAW_ORDER_PROC'),
        this,
        var('batch_name'),
        model.original_file_path,
        var('where_clause_source_col_name')
    )}}","{{ set_query_tagging() }}",
    """
    delete from {{ this }} where (ORDER_TIMESTAMP::DATE) between (SYSDATE()::DATE) -31 AND (SYSDATE()::DATE) -1
    """],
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
WITH child_ord1 AS (
    SELECT 
        child_ord.order_proc_id,
        child_ord.pat_enc_csn_id,
        child_ord.ordering_date,
        child_ord.proc_id,
        TO_CHAR(child_ord.ordering_date, 'yyyymm') || 
            ROW_NUMBER() OVER (PARTITION BY child_ord.pat_enc_csn_id, child_ord.clinical_svc_c ORDER BY child_ord.order_inst) AS abs_note_id,
        child_ord.order_inst AS order_time,
        child_ord.requested_spec_c,
        child_ord.name AS order_specialty,
        child_ord.department_id,
        CASE 
            WHEN UPPER(DEPARTMENT_NAME) LIKE '%EMERGENCY%' THEN 'ED' 
            ELSE 'INPATIENT' 
        END AS department_name,
        child_ord.loc_id,
        child_ord.loc_name,
        child_ord.pat_name,
        child_ord.instantiated_time,
        child_ord.serv_area_id,
        child_ord.order_type_c,
        child_ord.clinical_svc_c,
        child_ord.rn,
        child_ord.pat_mrn_id, -- AS Pat_Mrn_Orders, DOUBT
        child_ord.stat_comp_user_id,
        child_ord.stat_comp_dttm
    FROM (
        SELECT 
            o.abn_note_id, 
            o.pat_enc_csn_id, 
            o.order_proc_id,
            ROW_NUMBER() OVER(PARTITION BY o.pat_enc_csn_id, cnj.clinical_svc_c ORDER BY o.order_inst) AS rn,
            cnj.note_service_name AS name,
            cnj.clinical_svc_c AS requested_spec_c,
            o.ordering_date,
            o.order_time,
            o.order_inst,
            o.order_type_c,
            o.proc_id,
            o.description,
            op2.refd_to_prov_id,
            op3.stat_comp_user_id,
            op3.stat_comp_dttm,
            o.order_status_c,
            pat.PAT_MRN_ID,
            o.instantiated_time,
            loc.loc_id,
            loc.loc_name,
            dep.department_id,
            dep.department_name,
            pat.pat_name,
            cnj.clinical_svc_c,
            LOC.SERV_AREA_ID
        FROM {{ source('helix_analytics_de_proj_raw','RAW_ORDER_PROC') }} o 
        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EAP') }} e ON e.proc_id = o.proc_id
        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_EDP_PROC_CAT_INFO') }} ei ON ei.proc_cat_id = e.proc_cat_id
       
        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_REQUESTED_SPEC') }} zrsp ON zrsp.requested_spec_c = o.requested_spec_c

        
        LEFT JOIN {{ source('helix_analytics_de_proj_stg','STG_CLARITY_PATIENT') }} pat ON pat.pat_id = o.pat_id


        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ORDER_PROC_2') }} op2 ON op2.order_proc_id = o.order_proc_id
        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_ORDER_TYPE') }} ot ON ot.order_type_c = o.order_type_c
        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ORDER_PROC_3') }} op3 ON op3.order_id = o.order_proc_id
        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_DEP') }} dep ON dep.department_id = op2.pat_loc_id
        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_LOC') }} loc ON loc.loc_id = dep.rev_loc_id
        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_SER') }} ser ON ser.prov_id = op2.refd_to_prov_id
        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_REFERRAL_SOURCE') }} REF ON REF.referring_prov_id = op2.refd_to_prov_id

        LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_MMC_CONSULT_TRACK_JOIN_TBL') }} cnj ON cnj.proc_id = o.proc_id
        WHERE o.ordering_date BETWEEN DATE_TRUNC('DAY', CURRENT_DATE) - 31 AND DATE_TRUNC('DAY', CURRENT_DATE) - 1
        AND o.order_type_c = {{ var('fact_consults_detail')['order_type_c'] }}
        AND e.proc_cat_id IN {{ var('fact_consults_detail')['proc_cat_id'] }}
        AND o.instantiated_time IS NOT NULL
        AND REF.prov_type IS NULL
    ) child_ord
),

cte AS (
    SELECT 
        nei.note_id,
        hi.pat_enc_csn_id,
        pat.pat_mrn_id,
        ROW_NUMBER() OVER(PARTITION BY hi.pat_enc_csn_id, z.clinical_svc_c ORDER BY crt_inst_local_dttm) AS rownbr,
        z.clinical_svc_c,
        TRIM(z.name) AS name,
        crt_inst_local_dttm,
        CASE WHEN p_type.name = 'Physician' THEN NULL ELSE nei.author_user_id END AS house_staff_user_id,
        CASE WHEN p_type.name = 'Physician' THEN NULL ELSE n_prov.prov_name END AS house_staff_prov_name,
        CASE WHEN p_type.name = 'Physician' THEN NULL ELSE p_type.name END AS house_staff_prov_type,
        CASE WHEN p_type.name = 'Physician' THEN NULL ELSE TO_CHAR(crt_inst_local_dttm, 'MM/DD/YYYY HH12:MI:SS AM') END AS house_staff_note_date,
        CASE WHEN p_type.name = 'Physician' THEN nei.author_user_id ELSE emp.user_id END AS attending_user_id,
        CASE WHEN p_type.name = 'Physician' THEN n_prov.prov_name ELSE emp.name END AS attending_prov_name,
        CASE WHEN p_type.name = 'Physician' THEN p_type.name ELSE a_type.name END AS attending_prov_type,
        CASE WHEN p_type.name = 'Physician' THEN crt_inst_local_dttm ELSE c_note.link_dttm END AS attending_note_date,
        NOT_FILETM_LOC_DTTM AS NOTE_FILE_DTTM,
        UPD_AUT_LOCAL_DTTM,
        CASE 
            WHEN NOT_FILETM_LOC_DTTM > COALESCE(
                CASE WHEN p_type.name = 'Physician' THEN crt_inst_local_dttm ELSE c_note.link_dttm END,
                NOT_FILETM_LOC_DTTM
            )
            THEN NOT_FILETM_LOC_DTTM
            ELSE COALESCE(
                CASE WHEN p_type.name = 'Physician' THEN crt_inst_local_dttm ELSE c_note.link_dttm END,
                NOT_FILETM_LOC_DTTM
            )
        END AS final_note_file_dttm
    FROM {{ source('helix_analytics_de_proj_raw','RAW_HNO_INFO') }} hi
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_NOTE_ENC_INFO') }} nei ON hi.note_id = nei.note_id AND contact_num = 1

    LEFT JOIN {{ source('helix_analytics_de_proj_stg','STG_CLARITY_PATIENT') }} pat ON pat.pat_id = hi.pat_id


    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_CLINICAL_SVC') }} z ON z.clinical_svc_c = nei.author_service_c

    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CHILD_NOTE_INFO') }} c_note ON c_note.note_id = nei.note_id

    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_EMP') }} emp ON emp.user_id = c_note.link_user_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_SER') }} n_prov ON n_prov.prov_id = nei.auth_lnked_prov_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_NOTE_SER') }} p_type ON p_type.service_type_c = n_prov.provider_type_c
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_CLARITY_SER') }} a_prov ON a_prov.prov_id = emp.prov_id
    LEFT JOIN {{ source('helix_analytics_de_proj_raw','RAW_ZC_NOTE_SER') }} a_type ON a_type.service_type_c = a_prov.provider_type_c
    WHERE CRT_INST_LOCAL_DTTM BETWEEN DATE_TRUNC('DAY', CURRENT_DATE) - 31 AND DATE_TRUNC('DAY', CURRENT_DATE) - 1
        AND cnct_note_type_c IN {{ var('fact_consults_detail')['cnct_note_type_c'] }}
        AND (c_note.link_type_c = {{ var('fact_consults_detail')['link_type_c'] }} OR c_note.link_type_c IS NULL)
        AND hi.pat_enc_csn_id IS NOT NULL
        AND note_status_c <> {{ var('fact_consults_detail')['note_status_c'] }}
)

SELECT 
    child_ord1.abs_note_id AS CONSULT_DETAIL_ID, --ID
    CAST(child_ord1.order_proc_id AS VARCHAR) AS CONSULT_ORDER_ID,
    child_ord1.proc_id AS PROCEDURE_ID, --PROC_ID
    child_ord1.order_specialty AS SERVICE,
    child_ord1.requested_spec_c AS SERVICE_ID,
    CAST(child_ord1.department_name AS VARCHAR) AS ACCOUNT_TYPE,
    child_ord1.loc_id AS LOCATION_ID,
    CAST(child_ord1.loc_name AS VARCHAR) AS LOCATION,
    child_ord1.pat_enc_csn_id AS ACCOUNT, --from two ctes
    CAST(child_ord1.pat_mrn_id AS VARCHAR) AS MRN, -- from 2 ctes
    CASE 
        WHEN cte.HOUSE_STAFF_PROV_NAME IS NULL THEN 0
        ELSE DATEDIFF('minute', child_ord1.ORDER_TIME, cte.UPD_AUT_LOCAL_DTTM)
    END AS TIME_DIFF_TO_HS,
    CAST(cte.house_staff_prov_name AS VARCHAR) AS HOUSE_STAFF,
    cte.attending_prov_name AS ATTENDING,
    CASE 
        WHEN cte.ATTENDING_PROV_NAME IS NULL THEN 0
        ELSE DATEDIFF('minute', child_ord1.ORDER_TIME, cte.FINAL_NOTE_FILE_DTTM)
    END AS TIME_DIFF_TO_ATT,
    CASE 
        WHEN DATEDIFF('minute', child_ord1.ORDER_TIME, cte.FINAL_NOTE_FILE_DTTM) <= 24*60 THEN 1
        ELSE 0
    END AS COMPLETED_IN_24_HOURS,
    child_ord1.ORDER_TIME AS ORDER_TIMESTAMP,
    child_ord1.PAT_NAME AS PATIENT_NAME,
    1 AS THRESHOLD,
    cte.CRT_INST_LOCAL_DTTM AS CRT_INST_LOCAL_DATETIME,
    cte.FINAL_NOTE_FILE_DTTM AS FINAL_NOTE_FILE_DATETIME,
    cte.UPD_AUT_LOCAL_DTTM AS UPD_AUT_LOCAL_DATETIME,
    cte.NOTE_FILE_DTTM AS NOTE_FILE_DATETIME,
    child_ord1.RN AS ORDER_ROW,
    TO_DECIMAL(cte.ROWNBR) AS NOTE_ROW,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
FROM child_ord1
LEFT JOIN cte ON 
    cte.pat_enc_csn_id = child_ord1.pat_enc_csn_id
    AND cte.clinical_svc_c = child_ord1.clinical_svc_c
    AND child_ord1.order_time <= cte.crt_inst_local_dttm
    
{% if is_incremental() %}
    where   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

