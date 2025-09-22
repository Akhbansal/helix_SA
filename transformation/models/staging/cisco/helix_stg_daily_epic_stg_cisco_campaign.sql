--Model to load incremental data from STG_CISCO_CAMPAIGN

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_CAMPAIGN',
    unique_key='',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco', 'RAW_T_CAMPAIGN'),
        this,
        var('batch_name'),
        model.original_file_path,
        ''
    )}}","{{ set_query_tagging() }}", "TRUNCATE TABLE {{ this }}"],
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
    src.CampaignID AS CAMPAIGNID,
    src.CampaignName AS CAMPAIGNNAME,
    src.Enabled AS ENABLED,
    src.Deleted AS DELETED,
    src.AbandonEnabled AS ABANDONENABLED,
    src.AbandonPercent AS ABANDONPERCENT,
    src.NoAnswerCallback AS NOANSWERCALLBACK,
    src.BusyCallback AS BUSYCALLBACK,
    src.NoAnswerRingLimit AS NOANSWERRINGLIMIT,
    src.MaximumLineAgent AS MAXIMUMLINEAGENT,
    src.LinesPerAgent AS LINESPERAGENT,
    src.LeaveMessageEnabled AS LEAVEMESSAGEENABLED,
    src.MaxAttempts AS MAXATTEMPTS,
    src.WorkStartHours AS WORKSTARTHOURS,
    src.WorkStartMinutes AS WORKSTARTMINUTES,
    src.WorkEndHours AS WORKENDHOURS,
    src.WorkEndMinutes AS WORKENDMINUTES,
    src.HomeStartHours AS HOMESTARTHOURS,
    src.HomeStartMinutes AS HOMESTARTMINUTES,
    src.HomeEndHours AS HOMEENDHOURS,
    src.HomeEndMinutes AS HOMEENDMINUTES,
    src.HomeEnabled AS HOMEENABLED,
    src.WorkEnabled AS WORKENABLED,
    src.Description AS DESCRIPTION,
    src.BusyRetryEnabled AS BUSYRETRYENABLED,
    src.MaxBusyAttempts AS MAXBUSYATTEMPTS,
    src.AnswerDetectEnabled AS ANSWERDETECTENABLED,
    src.CallbackTimeLimit AS CALLBACKTIMELIMIT,
    src.MinimumCallDuration AS MINIMUMCALLDURATION,
    src.ExhaustedCallsEnabled AS EXHAUSTEDCALLSENABLED,
    src.EdgeDetectEnabled AS EDGEDETECTENABLED,
    src.QuickDetectEnabled AS QUICKDETECTENABLED,
    src.SPClosedRecordEnabled AS SPCLOSEDRECORDENABLED,
    src.SPClosedRecordCount AS SPCLOSEDRECORDCOUNT,
    src.PersonalizedCallbackEnabled AS PERSONALIZEDCALLBACKENABLED,
    src.ReleaseCallbackEnabled AS RELEASECALLBACKENABLED,
    src.RescheduleCallbackMode AS RESCHEDULECALLBACKMODE,
    src.IPTerminatingBeepDetect AS IPTERMINATINGBEEPDETECT,
    src.CampaignPurposeType AS CAMPAIGNPURPOSETYPE,
    src.IPAMDEnabled AS IPAMDENABLED,
    src.AMDTreatmentMode AS AMDTREATMENTMODE,
    src.UseGMTFromRegionPrefix AS USEGMTFROMREGIONPREFIX,
    src.ConfigParam AS CONFIGPARAM,
    src.AbandonCustomerCallback AS ABANDONCUSTOMERCALLBACK,
    src.AbandonedDialerCallback AS ABANDONEDDIALERCALLBACK,
    src.AnsweringMachineCallback AS ANSWERINGMACHINECALLBACK,
    src.PrefixDigits AS PREFIXDIGITS,
    src.WaitForBusyRetry AS WAITFORBUSYRETRY,
    src.DisableCPA AS DISABLECPA,
    src.CustomerNotHomeCallback AS CUSTOMERNOTHOMECALLBACK,
    src.DSTLocation AS DSTLOCATION,
    src.FutureUseInt1 AS FUTUREUSEINT1,
    src.FutureUseInt2 AS FUTUREUSEINT2,
    src.FutureUseInt3 AS FUTUREUSEINT3,
    src.FutureUseInt4 AS FUTUREUSEINT4,
    src.FutureUseInt5 AS FUTUREUSEINT5,
    src.FutureUseVarchar1 AS FUTUREUSEVARCHAR1,
    src.FutureUseVarchar2 AS FUTUREUSEVARCHAR2,
    src.FutureUseVarchar3 AS FUTUREUSEVARCHAR3,
    src.FutureUseFloat1 AS FUTUREUSEFLOAT1,
    src.FutureUseFloat2 AS FUTUREUSEFLOAT2,
    src.FutureUseFloat3 AS FUTUREUSEFLOAT3,
    src.CloseAbandonedToIVR AS CLOSEABANDONEDTOIVR,
    src.CancelledCallRetryTime AS CANCELLEDCALLRETRYTIME,
    src.CPAAnalysisPeriod AS CPAANALYSISPERIOD,
    src.CPAMaxTermToneAnalysis AS CPAMAXTERMTONEANALYSIS,
    src.PredictiveCorrectionPace AS PREDICTIVECORRECTIONPACE,
    src.PredictiveGain AS PREDICTIVEGAIN,
    src.PredictiveHistoricGain AS PREDICTIVEHISTORICGAIN,
    src.PredictiveLowAbandonGain AS PREDICTIVELOWABANDONGAIN,
    src.CancelRinging AS CANCELRINGING,
    src.EnableRecordWaveFile AS ENABLERECORDWAVEFILE,
    src.EnableMediaTermination AS ENABLEMEDIATERMINATION,
    src.CPAMinSilencePeriod AS CPAMINSILENCEPERIOD,
    src.CPAMinimumValidSpeech AS CPAMINIMUMVALIDSPEECH,
    src.CPAMaxTimeAnalysis AS CPAMAXTIMEANALYSIS,
    src.DepartmentID AS DEPARTMENTID,
    src.ChangeStamp AS CHANGESTAMP,
    src.DateTimeStamp AS DATETIMESTAMP,
    src.DSTLocationName AS DSTLOCATIONNAME,
    src.APIGenerated AS APIGENERATED,
    src.StartDate AS STARTDATE,
    src.EndDate AS ENDDATE,
    'EPIC' AS DATA_SOURCE_NAME,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_cisco", "RAW_T_CAMPAIGN") }} src
    
{% if is_incremental() %}
    WHERE   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}