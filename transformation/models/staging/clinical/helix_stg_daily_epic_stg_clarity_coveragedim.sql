
--Model to load incremental data from STG_CoverageDim

--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name..... :"~model.original_file_path, info=True) }}
{{ log("Target table name..... :"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='STG_CLARITY_COVERAGEDIM',
    unique_key='CoverageKey',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_raw_caboodle', 'RAW_COVERAGEDIM'),
        this,
        var('batch_name'),
        model.original_file_path,
        '_LastUpdatedInstant'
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
    RAW_COVERAGEDIM.CORPORATIONEPICID AS NATIVECORPORATIONID,--NATIVECORPORATIONID
    RAW_COVERAGEDIM.DIVISIONEPICID AS NATIVEDIVISIONID,--NATIVEDIVISIONID
    RAW_COVERAGEDIM.BENEFITPLANEPICID AS COVERAGEBENEFITPLANID,
    RAW_COVERAGEDIM.PAYOREPICID AS NATIVEPAYORID,--NATIVEPAYORID
    RAW_COVERAGEDIM.COVERAGEKEY AS NATIVEKEYID,--NATIVEKEYID
    RAW_COVERAGEDIM.COVERAGEEPICID AS NATIVECOVERAGEID,--NATIVECOVERAGEID
    RAW_COVERAGEDIM.CoverageKey AS CoverageKey,
    RAW_COVERAGEDIM.OwningServiceAreaKey AS OwningServiceAreaKey,
    RAW_COVERAGEDIM.ServiceAreaComboKey AS ServiceAreaComboKey,
    RAW_COVERAGEDIM.CoverageEpicId AS CoverageEpicId,
    RAW_COVERAGEDIM.CoverageFinancialClass AS CoverageFinancialClass,
    RAW_COVERAGEDIM.CoverageType AS CoverageType,
    RAW_COVERAGEDIM.CoverageAddress AS CoverageAddress,
    RAW_COVERAGEDIM.CoverageCity AS CoverageCity,
    RAW_COVERAGEDIM.CoverageStateOrProvince AS CoverageStateOrProvince,
    RAW_COVERAGEDIM.CoverageStateOrProvinceAbbreviation AS CoverageStateOrProvinceAbbreviation,
    RAW_COVERAGEDIM.CoveragePostalCode AS CoveragePostalCode,
    RAW_COVERAGEDIM.CoverageEffectiveDate AS CoverageEffectiveDate,
    RAW_COVERAGEDIM.CoverageTerminationDate AS CoverageTerminationDate,
    RAW_COVERAGEDIM.SubscriberNumber AS SubscriberNumber,
    RAW_COVERAGEDIM.SubscriberGroupNumber AS SubscriberGroupNumber,
    RAW_COVERAGEDIM.SubscriberName AS SubscriberName,
    RAW_COVERAGEDIM.SubscriberSsn AS SubscriberSsn,
    RAW_COVERAGEDIM.SubscriberAddress AS SubscriberAddress,
    RAW_COVERAGEDIM.SubscriberCity AS SubscriberCity,
    RAW_COVERAGEDIM.SubscriberStateOrProvince AS SubscriberStateOrProvince,
    RAW_COVERAGEDIM.SubscriberStateOrProvinceAbbreviation AS SubscriberStateOrProvinceAbbreviation,
    RAW_COVERAGEDIM.SubscriberPostalCode AS SubscriberPostalCode,
    RAW_COVERAGEDIM.SubscriberPhoneNumber AS SubscriberPhoneNumber,
    RAW_COVERAGEDIM.CorporationEpicId AS CorporationEpicId,
    RAW_COVERAGEDIM.CorporationName AS CorporationName,
    RAW_COVERAGEDIM.DivisionEpicId AS DivisionEpicId,
    RAW_COVERAGEDIM.DivisionName AS DivisionName,
    RAW_COVERAGEDIM.EmployerGroupName AS EmployerGroupName,
    RAW_COVERAGEDIM.IsCoverage AS IsCoverage,
    RAW_COVERAGEDIM.BenefitPlanEpicId AS BenefitPlanEpicId,
    RAW_COVERAGEDIM.BenefitPlanName AS BenefitPlanName,
    RAW_COVERAGEDIM.BenefitPlanProductType AS BenefitPlanProductType,
    RAW_COVERAGEDIM.BenefitPlanType AS BenefitPlanType,
    RAW_COVERAGEDIM.InPlanLifetimeMaximum AS InPlanLifetimeMaximum,
    RAW_COVERAGEDIM.OutOfPlanLifetimeMaximum AS OutOfPlanLifetimeMaximum,
    RAW_COVERAGEDIM.TotalPlanLifetimeMaximum AS TotalPlanLifetimeMaximum,
    RAW_COVERAGEDIM.IsBenefitPlan AS IsBenefitPlan,
    RAW_COVERAGEDIM.PayorEpicId AS PayorEpicId,
    RAW_COVERAGEDIM.PayorName AS PayorName,
    RAW_COVERAGEDIM.PayorFinancialClass AS PayorFinancialClass,
    RAW_COVERAGEDIM.PayorProductType AS PayorProductType,
    RAW_COVERAGEDIM.PayorAddress AS PayorAddress,
    RAW_COVERAGEDIM.PayorCity AS PayorCity,
    RAW_COVERAGEDIM.PayorStateOrProvince AS PayorStateOrProvince,
    RAW_COVERAGEDIM.PayorStateOrProvinceAbbreviation AS PayorStateOrProvinceAbbreviation,
    RAW_COVERAGEDIM.PayorPostalCode AS PayorPostalCode,
    RAW_COVERAGEDIM.PayorDistrict AS PayorDistrict,
    RAW_COVERAGEDIM.PayorCounty AS PayorCounty,
    RAW_COVERAGEDIM.PayorCountry AS PayorCountry,
    RAW_COVERAGEDIM.PayorPhoneNumber AS PayorPhoneNumber,
    RAW_COVERAGEDIM.IsPayor AS IsPayor,
    RAW_COVERAGEDIM.IsSelfPay AS IsSelfPay,
    RAW_COVERAGEDIM._CreationInstant AS _CreationInstant,
    RAW_COVERAGEDIM._LastUpdatedInstant AS _LastUpdatedInstant,
    RAW_COVERAGEDIM._IsInferred AS _IsInferred,
    RAW_COVERAGEDIM._IsDeleted AS _IsDeleted,
    RAW_COVERAGEDIM._PrimaryPackageToImpactRecord AS _PrimaryPackageToImpactRecord,
    RAW_COVERAGEDIM._MostRecentPackageToImpactRecord AS _MostRecentPackageToImpactRecord,
    RAW_COVERAGEDIM._NumberOfSources AS _NumberOfSources,
    RAW_COVERAGEDIM._HasSourceClarity AS _HasSourceClarity,
    RAW_COVERAGEDIM._DeletedFromSourceClarity AS _DeletedFromSourceClarity,
    RAW_COVERAGEDIM._HasSourceCaboodle AS _HasSourceCaboodle,
    RAW_COVERAGEDIM._DeletedFromSourceCaboodle AS _DeletedFromSourceCaboodle,
    RAW_COVERAGEDIM.ServiceAreaComboIdTypeId AS ServiceAreaComboIdTypeId,
    RAW_COVERAGEDIM.ServiceAreaNumericId AS ServiceAreaNumericId,
    RAW_COVERAGEDIM.ServiceAreaComboId AS ServiceAreaComboId,
    RAW_COVERAGEDIM.NcqaPlanType AS NcqaPlanType,
    RAW_COVERAGEDIM.IsCommercialNcqaProductLine AS IsCommercialNcqaProductLine,
    RAW_COVERAGEDIM.IsMedicareNcqaProductLine AS IsMedicareNcqaProductLine,
    RAW_COVERAGEDIM.IsMedicaidNcqaProductLine AS IsMedicaidNcqaProductLine,
    RAW_COVERAGEDIM.IsExchangeNcqaProductLine AS IsExchangeNcqaProductLine,
    RAW_COVERAGEDIM.IsSpecialNeedsPlanNcqaProductLine AS IsSpecialNeedsPlanNcqaProductLine,
    RAW_COVERAGEDIM.IsMedicareMedicaidPlanNcqaProductLine AS IsMedicareMedicaidPlanNcqaProductLine,
    RAW_COVERAGEDIM.IsMedicareCostNcqaProductLine AS IsMedicareCostNcqaProductLine,
    RAW_COVERAGEDIM._IsDeletedByMerge AS _IsDeletedByMerge,
    RAW_COVERAGEDIM.EmployerGroupAnniversaryDate AS EmployerGroupAnniversaryDate,
    RAW_COVERAGEDIM.ReferencePayer AS ReferencePayer,
    RAW_COVERAGEDIM.ReferenceFinancialClass AS ReferenceFinancialClass,
    RAW_COVERAGEDIM.ReferencePayerFinancialClass AS ReferencePayerFinancialClass,
    RAW_COVERAGEDIM.SubscriberDurableKey AS SubscriberDurableKey,
    RAW_COVERAGEDIM.SubscriberSourceDataDurableKey AS SubscriberSourceDataDurableKey,
    RAW_COVERAGEDIM.SubscriberCounty AS SubscriberCounty,
    RAW_COVERAGEDIM.EmployerGroupEpicId AS EmployerGroupEpicId,
    RAW_COVERAGEDIM.IsUndistributed AS IsUndistributed,
    RAW_COVERAGEDIM.PriorAuthOrganizationEpicId AS PriorAuthOrganizationEpicId,
    RAW_COVERAGEDIM.PriorAuthMembersLinked AS PriorAuthMembersLinked,
    RAW_COVERAGEDIM.CoverageVerificationEmployeeDurableKey AS CoverageVerificationEmployeeDurableKey,
    'EPIC' AS DATA_SOURCE_NAME,
    RAW_COVERAGEDIM._LastUpdatedInstant AS LAST_MODIFIED_DATE,
        {{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
    
FROM
    {{ source("helix_analytics_de_proj_raw_caboodle", "RAW_COVERAGEDIM") }} RAW_COVERAGEDIM
    

{% if is_incremental() %}
   WHERE RAW_COVERAGEDIM._LastUpdatedInstant > (select COALESCE(max(STG_CLARITY_COVERAGEDIM.LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

        