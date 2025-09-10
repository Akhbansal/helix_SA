--if value of materialized is 'table ' it will be a full load else it is 'incremental'

{{ log("Task Name.....:"~model.original_file_path, info=True) }}
{{ log("Target table name.....:"~this, info=True) }}

{{ config(
    materialized='incremental',
    alias='FACT_HIV_LABORATORY_RESULT',
    pre_hook=["{{ get_materialization() }}",
    "{{update_pre_data_load_task_run_stats(
        source('helix_analytics_de_proj_cdw', 'FACT_LAB'),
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


DROP TABLE IF EXISTS HIVLABSTAGE;

CREATE TEMPORARY TABLE HIVLABSTAGE AS
SELECT
L.LAB_ID AS LAB_ID ,
L.PATIENT_ID AS PATIENT_ID,
l.LAB_TEST_ID AS LAB_TEST_ID,
L.acct_num_id AS ACCOUNT_NUMBER,
L.ACCOUNT_TYPE_ID AS ACCOUNT_TYPE_ID ,
L.COLLECTION_DATETIME AS COLLECTION_DATETIME,
L.LAB_TEST_DATE AS LAB_TEST_DATE,
L.ORDERING_PROVIDER_ID AS ORDERING_PROVIDER_ID,
L.NATIVE_LAB_RESULT AS NATIVE_LAB_RESULT,
NUMERIC_LAB_RESULT AS NUMERIC_LAB_RESULT,
REPLACE(REPLACE(L.LAB_TEXT, CHR(13), ''),CHR(10), '') AS LAB_TEXT,
l.DEPARTMENT_ID AS DEPARTMENT_ID,
NULL as NORMALIZED_RESULT,
0 as pos_flag
,CURRENT_DATE() AS DATE
,CASE
WHEN Orgin IS NOT NULL THEN Orgin
WHEN ACCOUNT_TYPE_ID=3 THEN 'Emergancy'
WHEN ACCOUNT_TYPE_ID=4 THEN 'Inpatient'
ELSE 'Unknown' 
END as NORMALIZED_ACCOUNT_TYPE
,L.INPATIENT_ID AS INPATIENT_ID
,L.ER_VISIT_ID AS ER_VISIT_ID
,L.AMBSURG_ID AS AMBSURG_ID
,L.SOFT_CORRELATION_ID AS Accession_Number
FROM 
{{ source('helix_analytics_de_proj_cdw', 'FACT_LAB') }} l----EDM.LABS l
INNER JOIN {{ source('helix_analytics_de_proj_cdw', 'DIM_HIV_LAB_TEST') }} t ---- LOOKUPHIVLABTESTS t
ON t.LAB_TEST_ID=l.LAB_TEST_ID
LEFT JOIN (SELECT DEPARTMENT_ID_SK
		,DEPARTMENT_CODE
		,DEPARTMENT_DESCRIPTION
		,3 AS NormalizedAcctTypeID
		,'Emergancy' Orgin
	FROM {{ source('helix_analytics_de_proj_cdw', 'DIM_DEPARTMENT') }}
	WHERE DATA_SOURCE_NAME = 'SOFT'
		AND POSITION(NATIVE_DEPARTMENT_ID, '-') > 0
		AND substr(NATIVE_DEPARTMENT_ID, - 2) IN (
			'SE'
			,'FE'
			,'WE'
			)
	
	UNION
	
	SELECT DEPARTMENT_ID_SK
		,DEPARTMENT_CODE
		,DEPARTMENT_DESCRIPTION
		,3 AS NormalizedAcctTypeID
		,'Emergancy'
	FROM {{ source('helix_analytics_de_proj_cdw', 'DIM_DEPARTMENT') }}
	WHERE DEPARTMENT_ID_SK IN (
			28
			,279
			,280
			,5523
			,5529
			,5183
			)
	
	UNION
	
	SELECT DEPARTMENT_ID_SK
		,DEPARTMENT_CODE
		,DEPARTMENT_DESCRIPTION
		,4 NormalizedAcctTypeID
		,'Inpatient'
	FROM {{ source('helix_analytics_de_proj_cdw', 'DIM_DEPARTMENT') }}
	WHERE DATA_SOURCE_NAME = 'SOFT'
		AND POSITION(NATIVE_DEPARTMENT_ID, '-') > 0
		AND substr(NATIVE_DEPARTMENT_ID, - 2) IN (
			'SI'
			,'FI'
			,'WI'
			)
	
	UNION
	
	SELECT DEPARTMENT_ID_SK
		,DEPARTMENT_CODE
		,DEPARTMENT_DESCRIPTION
		,4 NormalizedAcctTypeID
		,'Inpatient'
	FROM {{ source('helix_analytics_de_proj_cdw', 'DIM_DEPARTMENT') }}
	WHERE B_NURSING_STATION = 1
	) d
ON d.DEPARTMENT_ID_SK=l.DEPARTMENT_ID;
--WHERE l.CollectionDateTime BETWEEN TRUNC(add_months(SYSDATE,-1))  AND TRUNC(SYSDATE + 1) - INTERVAL '1' second;
----COMMIT;
--delete current from last month
DELETE FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_HIV_LABORATORY_RESULT') }} HL
WHERE EXISTS
(
SELECT * FROM HIVLABSTAGE HLS WHERE HLS.LAB_ID=HL.LAB_ID
);
----COMMIT;
--run stored procedure to normailze HIV lab results
----NormalizeLabResults;
---CREATE OR REPLACE PROCEDURE HIV.NORMALIZELABRESULTS
----IS
----Begin
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE lab_text LIKE '%PRELIMINARY REACTIVE%'
AND LAB_TEST_ID IN (111513,111513,115166,115166);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE NATIVE_LAB_RESULT IN ('REACTIVE','Reactive')
AND LAB_TEST_ID IN (111513,111513,115166,115166);
--Normalize HIV Ag/Ab Combo Negative results
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT LIKE 'Nonreactive%'
AND LAB_TEST_ID IN (111513,111513,115166,115166,115007);
UPDATE {{ source('helix_analytics_de_proj_cdw', 'FACT_HIV_LABORATORY_RESULT') }}
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEST_ID=115007 AND NATIVE_LAB_RESULT='Negative';
--'HIV 1/2 Antibody-Reflex from Rapid'
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE NATIVE_LAB_RESULT IN ('REACTIVE')
AND LAB_TEST_ID IN (115007);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE LAB_TEXT LIKE 'PRELIMINARY REACTIVE%'
AND LAB_TEST_ID IN (115007);
--Normailized 'HIV, Rapid Screen Negative
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE NATIVE_LAB_RESULT IN ('NEGATIVE','Negative','N','False +')
AND LAB_TEST_ID IN (109866);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT LIKE 'Negative%'
AND LAB_TEST_ID IN (109866);
--Normailized HIV, Rapid Screen Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE NATIVE_LAB_RESULT IN ('SCREEN +','Screen +')
AND LAB_TEST_ID IN (109866);
--Normailized Oral HIV Screen, ER Rapid Protocol Negative
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE NATIVE_LAB_RESULT IN ('K Negative','NEG','Negative','negative')
AND LAB_TEST_ID IN (111287);
--Normailized Oral HIV Screen, ER Rapid Protocol Negative
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT LIKE 'Negative%'
AND LAB_TEST_ID IN (111287);
--Normailized Oral HIV Screen, ER Rapid Protocol Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE NATIVE_LAB_RESULT IN ('SCREEN +')
AND LAB_TEST_ID IN (111287);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE LAB_TEXT LIKE 'SCREEN +%'
AND LAB_TEST_ID IN (111287);
--Normailized 'HIV, Diagnostic' Negative
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE NATIVE_LAB_RESULT IN ('NEG','Negative','neg')
AND LAB_TEST_ID IN (111341);
--Normailized 'HIV, Diagnostic' Negative
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT LIKE 'Nonreactive%'
AND LAB_TEST_ID IN (111341);
--Normailized 'HIV, Diagnostic' Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT LIKE 'HIV POSITIVE%'
AND LAB_TEST_ID IN (111341);
--Normailized 'HIV, Diagnostic' Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT LIKE 'POSITIVE%'
AND LAB_TEST_ID IN (111341);
--'HIV DIAGNOSTIC'
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE NATIVE_LAB_RESULT IN ('NEG','Negative','neg','Negative  ')
AND LAB_TEST_ID IN (104804);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT LIKE 'Positive%'
AND LAB_TEST_ID IN (104804);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE lower(LAB_TEXT) LIKE '%indeterminate%'
AND LAB_TEST_ID IN (104804);
--Normailized 'Multispot HIV Interpretation - Reflex from Rapid' Negative
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT LIKE 'Nonreactive%'
AND LAB_TEST_ID IN (111343);
--Normailized 'Multispot HIV Interpretation - Reflex from Rapid' Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT LIKE 'HIV POSITIVE%'
AND LAB_TEST_ID IN (111343);
--Normailized 'Multispot HIV Interpretation - Reflex from Rapid' Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)', pos_flag=1
WHERE LAB_TEXT LIKE 'POSITIVE%'
AND LAB_TEST_ID IN (111343);
--Normailized 'Multispot HIV Interpretation - Reflex from Rapid' Negative
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE LAB_TEXT LIKE 'Nonreactive%'
AND LAB_TEST_ID IN (114588);
 
--Normailized 'Multispot HIV Interpretation - Reflex from Rapid' Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)', pos_flag=1
WHERE LAB_TEXT LIKE 'HIV POSITIVE%'
AND LAB_TEST_ID IN (114588);
--Normailized 'Multispot HIV Interpretation - Reflex from Rapid' Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)', pos_flag=1
WHERE LAB_TEXT LIKE 'POSITIVE%'
AND LAB_TEST_ID IN (114588);
--Normailized 'HIV-1 RNA Qualitative' Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE NATIVE_LAB_RESULT IN ('Detected','REACTIVE')
AND LAB_TEST_ID IN (111217,116760);
--Normailized 'HIV-1 RNA Qualitative' Positive
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT like 'Detected%'
AND LAB_TEST_ID IN (111217,116760);
--Normailized 'HIV-1 RNA Qualitative' Negative
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT like 'Not Detected%'
AND LAB_TEST_ID IN (111217,116760);
--'Multispot HIV 1/2'
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE LAB_TEXT LIKE 'Nonreactive or Indeterminate%' AND LAB_TEST_ID IN (111483);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT like 'Detected%'
 AND LAB_TEST_ID IN (111483);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT LIKE 'HIV POSITIVE%'AND LAB_TEST_ID IN (111483);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT IN('POSITIVE FOR HIV 1 ANTIBODIES Laboratory evidence of HIV-1 infection is present.',
'POSITIVE FOR HIV 1 ANTIBODIES Laboratory evidence of HIV-1 infection is present. Laboratory evidence of HIV infection is present. HIV antibodies could not be differentiated as HIV-1 or HIV-2. Additional testing for HIV-1 RNA and HIV-2 RNA or DNA is warranted. This is a corrected result. Previously reported as HIV POSITIVE   on 2015-04-06 12:04:00',
'POSITIVE FOR HIV 2 ANTIBODIES Laboratory evidence of HIV-2 infection is present.')
AND LAB_TEST_ID IN (111483);
--'HIV II Western Blot'
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT like 'Detected%'
AND LAB_TEST_ID IN (110024);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE NATIVE_LAB_RESULT IN ('Positive','POSITIVE')
AND LAB_TEST_ID IN (110024);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE NATIVE_LAB_RESULT IN ('Negative','NEG','NEGATIVE')
AND LAB_TEST_ID IN (110024);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE lower(LAB_TEXT) LIKE  'nonreactive%'
AND LAB_TEST_ID IN (110024);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT ='--------------TESTS-------------RESULTS--------UNITS--REF. RANGE--- HIV 2 Antibody, Immunoblot   NEGATIVE                 NEGATIVE'
AND LAB_TEST_ID IN (110024);
--'HIV-1 Ab (WB)'
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Indeterminate'
WHERE LAB_TEXT IN
(
'Please, call Virology at (718) 920 5567. HIV-1 Ab is Indeterminate, please resubmit blood after 30 days.',
'Please, call Virology 718 920 5567. HIV-1 Ab is Indeterminate, please resubmit blood within 30 days.',
'HIV-1 Ab is Indeterminate, please resubmit blood within 30 days.',
'HIV-1 Ab is Indeterminate, please resubmit blood after 30 days.',
'Please, call Virology at 718 920 5567. HIV-1 Ab is Indeterminate, please resubmit blood after 30 days.',
'Please call Virology 1-718-920-5567. HIV-1 Ab is Indeterminate, please resubmit blood after 30 days.',
'HIV-1 Ab is Negative, confirmed by Western Blot.',
'QNS for send out for HIV 2. HIV-1 Ab is Indeterminate, please resubmit blood after 30 days.'
)
AND LAB_TEST_ID IN (110335);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT IN
(
'HIV-1 Ab is Negative, confirmed by Western Blot.'
)
AND LAB_TEST_ID IN (110335);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT IN
(
'HIV-1 Ab is POSITIVE, confirmed by Western Blot.'
)
AND LAB_TEST_ID IN (110335);
--'HIV Diagnostic, L&D Rapid Protocol'
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE NATIVE_LAB_RESULT IN (' Reactive','Screen +','Reactive')
AND LAB_TEST_ID IN (104873);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE LAB_TEXT LIKE '%REACTIVE%'
AND LAB_TEST_ID IN (104873) AND NORMALIZED_RESULT IS null;
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE NATIVE_LAB_RESULT IN ('NonReact','Negative',' NonReact')
AND LAB_TEST_ID IN (104873);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT LIKE '%Non Reactive%'
AND LAB_TEST_ID IN (104873);
--Update Viral Loads to Positive and Negative
UPDATE HIVLABSTAGE 
SET NORMALIZED_RESULT='Positive (Confirmed)',
pos_flag=1
WHERE LAB_TEST_ID IN(109981,105227,105226,5753,3311,3) and NATIVE_LAB_RESULT like '%>%' OR TO_NUMBER(NATIVE_LAB_RESULT)=1;
UPDATE HIVLABSTAGE 
SET NORMALIZED_RESULT='Positive (Confirmed)',
pos_flag=1
WHERE LAB_TEST_ID IN(3824) and (TO_NUMBER(NATIVE_LAB_RESULT)=1 AND NUMERIC_LAB_RESULT>=50) OR NATIVE_LAB_RESULT like '%>%';
update HIVLABSTAGE 
SET NORMALIZED_RESULT='Positive (Confirmed)',
pos_flag=1
WHERE LAB_TEST_ID IN(114818)
and 
		(
		(TO_number(NATIVE_LAB_RESULT) = 1 and NATIVE_LAB_RESULT <> '.')
		or 
		(NATIVE_LAB_RESULT = 'See Note ' and LAB_TEXT like '%>%')
		);
--'HIV-1/2 Ab (CIA)'
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE NATIVE_LAB_RESULT IN ('Negative')
AND LAB_TEST_ID IN (110333);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE LAB_TEXT like ('Nonreactive%')
AND LAB_TEST_ID IN (110333);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE NATIVE_LAB_RESULT IN ('REACTIVE','Reactive')
AND LAB_TEST_ID IN (110333);
---'HIV-1/2 AB (EIA)'
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE NATIVE_LAB_RESULT IN ('Negative')
AND LAB_TEST_ID IN (105229);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE lower(LAB_TEXT) LIKE '%positive test confirmed by western blot%'
AND LAB_TEST_ID IN (105229);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Negative'
WHERE lower(LAB_TEXT) LIKE 'non reactive%'
AND LAB_TEST_ID IN (105229);
----	116033 'HIV -1/2 Ab Differentiation Assay'
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE lower(LAB_TEXT) LIKE 'hiv-2 positive with hiv-1 cross-reactivity%'
AND LAB_TEST_ID IN (116033,116759);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE lower(LAB_TEXT) LIKE 'hiv positive untypable (undifferentiated)%'
AND LAB_TEST_ID IN (116033,116759);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT LIKE 'HIV-1 POSITIVE%'
AND LAB_TEST_ID IN (116033,116759);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Confirmed)',pos_flag=1
WHERE LAB_TEXT LIKE 'HIV-2 POSITIVE%'
AND LAB_TEST_ID IN (116033,116759);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE LAB_TEXT LIKE 'HIV Negative%'
AND LAB_TEST_ID IN (116033,116759);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE upper(LAB_TEXT) LIKE 'HIV-1 INDETERMINATE %'
AND LAB_TEST_ID IN (116033,116759);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE upper(LAB_TEXT) LIKE 'HIV-2 INDETERMINATE %'
AND LAB_TEST_ID IN (116033,116759);
UPDATE HIVLABSTAGE
SET NORMALIZED_RESULT='Positive (Unconfirmed)'
WHERE upper(LAB_TEXT) LIKE 'HIV INDETERMINATE %'
AND LAB_TEST_ID IN (116033,116759);
---COMMIT;
---END;


/*=========
--Insert new/updated results from the past month*/


SELECT
	LAB_ID
	, PATIENT_ID
	, LAB_TEST_ID
	, ACCOUNT_NUMBER
	, ACCOUNT_TYPE_ID
	, COLLECTION_DATETIME
	, LAB_TEST_DATE
	, ORDERING_PROVIDER_ID
	, NATIVE_LAB_RESULT
	, NUMERIC_LAB_RESULT
	, LAB_TEXT
	, DEPARTMENT_ID
	, NORMALIZED_RESULT
	, POS_FLAG
	,CURRENT_DATE()
	,NORMALIZED_ACCOUNT_TYPE
	,INPATIENT_ID
	,ER_VISIT_ID
	,AMBSURG_ID
	,Accession_Number
FROM HIVLABSTAGE;
---- COMMIT;
DELETE FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_HIV_LABORATORY_RESULT') }} l WHERE TO_NUMBER(l.ACCOUNT_NUMBER)=0;
 
 --clean up staging
----execute immediate 'TRUNCATE TABLE HIVLABSTAGE';
----COMMIT;
DROP TABLE HIVLABSTAGE;
--Normalize Confirmed Positive
UPDATE {{ source('helix_analytics_de_proj_cdw', 'FACT_HIV_LABORATORY_RESULT') }} L
SET NORMALIZED_RESULT='Positive (Confirmed)'
WHERE EXISTS
(
SELECT * from
(SELECT DISTINCT l.ACCOUNT_NUMBER FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_HIV_LABORATORY_RESULT') }} l, CDW_CLINICAL.DIM_HIV_LAB_TEST t WHERE t.LAB_TEST_ID=l.LAB_TEST_ID and l.POS_FLAG=1 AND ACCOUNT_NUMBER!='0' AND t.REFLEX=1)posonfirm
WHERE
posonfirm.ACCOUNT_NUMBER=l.ACCOUNT_NUMBER AND l.NORMALIZED_RESULT!='Positive (Confirmed)'
);
---COMMIT;
--Normalize Confirmed Positive
UPDATE {{ source('helix_analytics_de_proj_cdw', 'FACT_HIV_LABORATORY_RESULT') }} l
SET NORMALIZED_RESULT='Negative'
WHERE EXISTS
(
SELECT * from
(SELECT DISTINCT ACCOUNT_NUMBER FROM {{ source('helix_analytics_de_proj_cdw', 'FACT_HIV_LABORATORY_RESULT') }} l WHERE LAB_TEST_ID=111217 AND NORMALIZED_RESULT='Negative' AND ACCOUNT_NUMBER!=0)negonfirm
WHERE
negonfirm.ACCOUNT_NUMBER=l.ACCOUNT_NUMBER 
AND l.NORMALIZED_RESULT!='Positive (Confirmed)'
);

{% if is_incremental() %}
    WHERE STG_CLARITY_PAT_ENC.LAST_MODIFIED_DATE > (select COALESCE(max(LAST_MODIFIED_DATE), '1900-01-01') from {{this}})
     AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}