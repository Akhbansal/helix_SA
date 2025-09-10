
--Model to load incremental data from STG_CISCO_CAMPAIGN

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CISCO_CAMPAIGN',
    unique_key='CAMPAIGNID',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_cisco', 'RAW_CAMPAIGN'),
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


        
SELECT 
    RAW_CAMPAIGN.CampaignID AS CAMPAIGNID,
    RAW_CAMPAIGN.CampaignName AS CAMPAIGNNAME,
    RAW_CAMPAIGN.Enabled AS ENABLED,
    RAW_CAMPAIGN.Deleted AS DELETED,
    RAW_CAMPAIGN.AbandonEnabled AS ABANDONENABLED,
    RAW_CAMPAIGN.AbandonPercent AS ABANDONPERCENT,
    RAW_CAMPAIGN.NoAnswerCallback AS NOANSWERCALLBACK,
    RAW_CAMPAIGN.BusyCallback AS BUSYCALLBACK,
    RAW_CAMPAIGN.NoAnswerRingLimit AS NOANSWERRINGLIMIT,
    RAW_CAMPAIGN.MaximumLineAgent AS MAXIMUMLINEAGENT,
    RAW_CAMPAIGN.LinesPerAgent AS LINESPERAGENT,
    RAW_CAMPAIGN.LeaveMessageEnabled AS LEAVEMESSAGEENABLED,
    RAW_CAMPAIGN.MaxAttempts AS MAXATTEMPTS,
    RAW_CAMPAIGN.WorkStartHours AS WORKSTARTHOURS,
    RAW_CAMPAIGN.WorkStartMinutes AS WORKSTARTMINUTES,
    RAW_CAMPAIGN.WorkEndHours AS WORKENDHOURS,
    RAW_CAMPAIGN.WorkEndMinutes AS WORKENDMINUTES,
    RAW_CAMPAIGN.HomeStartHours AS HOMESTARTHOURS,
    RAW_CAMPAIGN.HomeStartMinutes AS HOMESTARTMINUTES,
    RAW_CAMPAIGN.HomeEndHours AS HOMEENDHOURS,
    RAW_CAMPAIGN.HomeEndMinutes AS HOMEENDMINUTES,
    RAW_CAMPAIGN.HomeEnabled AS HOMEENABLED,
    RAW_CAMPAIGN.WorkEnabled AS WORKENABLED,
    RAW_CAMPAIGN.Description AS DESCRIPTION,
    RAW_CAMPAIGN.BusyRetryEnabled AS BUSYRETRYENABLED,
    RAW_CAMPAIGN.MaxBusyAttempts AS MAXBUSYATTEMPTS,
    RAW_CAMPAIGN.AnswerDetectEnabled AS ANSWERDETECTENABLED,
    RAW_CAMPAIGN.CallbackTimeLimit AS CALLBACKTIMELIMIT,
    RAW_CAMPAIGN.MinimumCallDuration AS MINIMUMCALLDURATION,
    RAW_CAMPAIGN.ExhaustedCallsEnabled AS EXHAUSTEDCALLSENABLED,
    RAW_CAMPAIGN.EdgeDetectEnabled AS EDGEDETECTENABLED,
    RAW_CAMPAIGN.QuickDetectEnabled AS QUICKDETECTENABLED,
    RAW_CAMPAIGN.SPClosedRecordEnabled AS SPCLOSEDRECORDENABLED,
    RAW_CAMPAIGN.SPClosedRecordCount AS SPCLOSEDRECORDCOUNT,
    RAW_CAMPAIGN.PersonalizedCallbackEnabled AS PERSONALIZEDCALLBACKENABLED,
    RAW_CAMPAIGN.ReleaseCallbackEnabled AS RELEASECALLBACKENABLED,
    RAW_CAMPAIGN.RescheduleCallbackMode AS RESCHEDULECALLBACKMODE,
    RAW_CAMPAIGN.IPTerminatingBeepDetect AS IPTERMINATINGBEEPDETECT,
    RAW_CAMPAIGN.CampaignPurposeType AS CAMPAIGNPURPOSETYPE,
    RAW_CAMPAIGN.IPAMDEnabled AS IPAMDENABLED,
    RAW_CAMPAIGN.AMDTreatmentMode AS AMDTREATMENTMODE,
    RAW_CAMPAIGN.UseGMTFromRegionPrefix AS USEGMTFROMREGIONPREFIX,
    RAW_CAMPAIGN.ConfigParam AS CONFIGPARAM,
    RAW_CAMPAIGN.AbandonCustomerCallback AS ABANDONCUSTOMERCALLBACK,
    RAW_CAMPAIGN.AbandonedDialerCallback AS ABANDONEDDIALERCALLBACK,
    RAW_CAMPAIGN.AnsweringMachineCallback AS ANSWERINGMACHINECALLBACK,
    RAW_CAMPAIGN.PrefixDigits AS PREFIXDIGITS,
    RAW_CAMPAIGN.WaitForBusyRetry AS WAITFORBUSYRETRY,
    RAW_CAMPAIGN.DisableCPA AS DISABLECPA,
    RAW_CAMPAIGN.CustomerNotHomeCallback AS CUSTOMERNOTHOMECALLBACK,
    RAW_CAMPAIGN.DSTLocation AS DSTLOCATION,
    RAW_CAMPAIGN.FutureUseInt1 AS FUTUREUSEINT1,
    RAW_CAMPAIGN.FutureUseInt2 AS FUTUREUSEINT2,
    RAW_CAMPAIGN.FutureUseInt3 AS FUTUREUSEINT3,
    RAW_CAMPAIGN.FutureUseInt4 AS FUTUREUSEINT4,
    RAW_CAMPAIGN.FutureUseInt5 AS FUTUREUSEINT5,
    RAW_CAMPAIGN.FutureUseVarchar1 AS FUTUREUSEVARCHAR1,
    RAW_CAMPAIGN.FutureUseVarchar2 AS FUTUREUSEVARCHAR2,
    RAW_CAMPAIGN.FutureUseVarchar3 AS FUTUREUSEVARCHAR3,
    RAW_CAMPAIGN.FutureUseFloat1 AS FUTUREUSEFLOAT1,
    RAW_CAMPAIGN.FutureUseFloat2 AS FUTUREUSEFLOAT2,
    RAW_CAMPAIGN.FutureUseFloat3 AS FUTUREUSEFLOAT3,
    RAW_CAMPAIGN.CloseAbandonedToIVR AS CLOSEABANDONEDTOIVR,
    RAW_CAMPAIGN.CancelledCallRetryTime AS CANCELLEDCALLRETRYTIME,
    RAW_CAMPAIGN.CPAAnalysisPeriod AS CPAANALYSISPERIOD,
    RAW_CAMPAIGN.CPAMaxTermToneAnalysis AS CPAMAXTERMTONEANALYSIS,
    RAW_CAMPAIGN.PredictiveCorrectionPace AS PREDICTIVECORRECTIONPACE,
    RAW_CAMPAIGN.PredictiveGain AS PREDICTIVEGAIN,
    RAW_CAMPAIGN.PredictiveHistoricGain AS PREDICTIVEHISTORICGAIN,
    RAW_CAMPAIGN.PredictiveLowAbandonGain AS PREDICTIVELOWABANDONGAIN,
    RAW_CAMPAIGN.CancelRinging AS CANCELRINGING,
    RAW_CAMPAIGN.EnableRecordWaveFile AS ENABLERECORDWAVEFILE,
    RAW_CAMPAIGN.EnableMediaTermination AS ENABLEMEDIATERMINATION,
    RAW_CAMPAIGN.CPAMinSilencePeriod AS CPAMINSILENCEPERIOD,
    RAW_CAMPAIGN.CPAMinimumValidSpeech AS CPAMINIMUMVALIDSPEECH,
    RAW_CAMPAIGN.CPAMaxTimeAnalysis AS CPAMAXTIMEANALYSIS,
    RAW_CAMPAIGN.DepartmentID AS DEPARTMENTID,
    RAW_CAMPAIGN.ChangeStamp AS CHANGESTAMP,
    RAW_CAMPAIGN.DateTimeStamp AS DATETIMESTAMP,
    RAW_CAMPAIGN.DSTLocationName AS DSTLOCATIONNAME,
    RAW_CAMPAIGN.APIGenerated AS APIGENERATED,
    RAW_CAMPAIGN.StartDate AS STARTDATE,
    RAW_CAMPAIGN.EndDate AS ENDDATE,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_CAMPAIGN.LAST_MODIFIED_DATE AS LAST_MODIFIED_DATE,
    {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_cisco", "RAW_CAMPAIGN") }} RAW_CAMPAIGN
    
{% if is_incremental() %}
    WHERE RAW_CAMPAIGN.LAST_MODIFIED_DATE > (select COALESCE(max(STG_CISCO_CAMPAIGN.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        