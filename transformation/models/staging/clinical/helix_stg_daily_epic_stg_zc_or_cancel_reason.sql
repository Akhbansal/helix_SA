
	--Model to load incremental data from STG_ZC_OR_CANCEL_REASON

	--if value of materialized is 'table ' it will be a full load else it is 'incremental'

	{{ log("Task Name..... :"~model.original_file_path, info=True) }}
	{{ log("Target table name..... :"~this, info=True) }}

	{{ config(
		materialized='incremental',
		alias='STG_ZC_OR_CANCEL_REASON',
		unique_key='CANCEL_REASON_C',
		pre_hook=["{{ get_materialization() }}",
		"{{update_pre_data_load_task_run_stats(
			source('helix_analytics_de_proj_raw', 'RAW_ZC_OR_CANCEL_RSN'),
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
		RAW_ZC_OR_CANCEL_RSN.CANCEL_REASON_C AS CANCEL_REASON_C,
		RAW_ZC_OR_CANCEL_RSN.NAME AS NAME,
		RAW_ZC_OR_CANCEL_RSN.TITLE AS TITLE,
		RAW_ZC_OR_CANCEL_RSN.ABBR AS ABBR,
		RAW_ZC_OR_CANCEL_RSN.INTERNAL_ID AS INTERNAL_ID,
		'EPIC' AS DATA_SOURCE_NAME,
		{{ get_ts_usr_acname(var('batch_name'),var('job_name')) }}
		
	FROM
		{{ source("helix_analytics_de_proj_raw", "RAW_ZC_OR_CANCEL_RSN") }} RAW_ZC_OR_CANCEL_RSN
		

{% if is_incremental() %}
    WHERE NOT EXISTS (SELECT 1 FROM {{this}} C WHERE (RAW_ZC_OR_CANCEL_RSN.CANCEL_REASON_C) = (C.CANCEL_REASON_C))
    AND   {{ get_restartability_code(var('batch_name'),var('job_name')) }}
{% endif %}

			