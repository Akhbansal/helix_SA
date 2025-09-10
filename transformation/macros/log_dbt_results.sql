{% macro log_dbt_results(results) %}
 
    {{ log("Starting the execution for macro", info=True) }}
 
    {%- if execute -%}
 
        {%- set parsed_results = parse_dbt_results(results) -%}
 
        {{ log(parsed_results, info=True) }}
 
        {%- for parsed_result_list in parsed_results -%}
            {{ log(parsed_result_list, info=True) }}
 
            {%- if parsed_results | length  > 0 -%}
               
                {%- set task_name = parsed_result_list.get('name') -%}  
                {%- set model_execution_id = parsed_result_list.get('model_execution_id') -%}
                {%- set ERROR_MESSAGE = parsed_result_list.get('ERROR_MSG') -%}            
                {{ log("task_name: " + task_name, info=True) }}
                {{ log("ERROR_MESSAGE: " + ERROR_MESSAGE, info=True) }}
            {%- endif -%}
 
            {% if "Runtime Error" in ERROR_MESSAGE %}
                {% set ERROR_TYPE = "Runtime Error" %}
            {% elif "Compilation Error" in ERROR_MESSAGE %}
                {% set ERROR_TYPE = "Compilation Error" %}
            {% elif "Database Error" in ERROR_MESSAGE %}
                {% set ERROR_TYPE = "Database Error" %}
            {% else %}
                {% set ERROR_TYPE = "Other Error" %}
            {% endif %}
            {%- set task_run_stats_tbl_name =  source('helix_analytics_de_proj_audit', 'TASK_RUN_STATS')  -%}
            {% set quoted_task_stats_table = task_run_stats_tbl_name.render() %}
            {% set results = run_query("SELECT EXECUTION_RUN_ID, TASK_ID, JOB_RUN_ID FROM " ~  quoted_task_stats_table  ~ " where STATUS = 'RUNNING' AND TASK_NAME LIKE '%" ~ task_name ~ "%'") %}
            {{ log(results, info=True) }}
 
            {%- if results and results.rows|length > 0 -%}
                {%- set EXECUTION_RUN_ID = results.rows[0][0] -%}
                {%- set TASK_ID = results.rows[0][1] -%}
                {%- set JOB_RUN_ID = results.rows[0][2] -%}
            {%- else -%}
                {%- set EXECUTION_RUN_ID = 0 -%}
                {%- set TASK_ID = 0 -%}
                {%- set JOB_RUN_ID = 0 -%}
            {%- endif -%}
 
            {{ log(EXECUTION_RUN_ID, info=True) }}
            {{ log(TASK_ID, info=True) }}
            {{ log('TASK_ID Available', info=True) }}
 
            {%- set job_run_stats_tbl_name =  source('helix_analytics_de_proj_audit', 'JOB_RUN_STATS')  -%}
            {% set quoted_job_stats_table = job_run_stats_tbl_name.render() %}
            {% set result_run_stats = run_query("SELECT JOB_ID FROM " ~  quoted_job_stats_table  ~ " where  STATUS = 'RUNNING' AND EXECUTION_RUN_ID = '" ~ EXECUTION_RUN_ID ~ "'") %}
            {%- if result_run_stats and result_run_stats.rows|length > 0 -%}
                {%- set JOB_ID = result_run_stats.rows[0][0] -%}
            {%- else -%}
                {%- set JOB_ID = 0 -%}
            {%- endif -%}
 
            {%- set batch_run_stats_tbl_name =  source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS')  -%}
            {% set quoted_batch_stats_table = batch_run_stats_tbl_name.render() %}
            {% set result_batch_run_stats = run_query("SELECT BATCH_ID FROM " ~  quoted_batch_stats_table  ~ " where STATUS = 'RUNNING' AND EXECUTION_RUN_ID = '" ~ EXECUTION_RUN_ID ~ "'") %}
            {%- if result_batch_run_stats and result_batch_run_stats.rows|length > 0 -%}
                {%- set BATCH_ID = result_batch_run_stats.rows[0][0] -%}
            {%- else -%}
                {%- set BATCH_ID = 0 -%}
            {%- endif -%}
 
            {% set insert_dbt_results_query -%}
                insert into {{ source('helix_analytics_de_proj_audit', 'ERROR_STATS') }}
                    (
                    EXECUTION_RUN_ID,
                    ERROR_ID,
                    JOB_ID,
                    TASK_ID,
                    BATCH_ID,
                    ERROR_MSG,
                    ERROR_TYPE,
                    MODEL_EXECUTION_ID
                ) SELECT
                    '{{ EXECUTION_RUN_ID }}',
                    2,
                    {{ JOB_ID }},
                    {{ TASK_ID }},
                    {{ BATCH_ID }},
                    '{{ ERROR_MESSAGE }}',
                    '{{ERROR_TYPE}}',
                    '{{MODEL_EXECUTION_ID}}'    
                    WHERE ('{{ ERROR_MESSAGE }}' LIKE '%Error%'  
                    OR '{{ ERROR_MESSAGE }}' LIKE '%fail%' )
                    AND {{TASK_ID}} <> 0 -- This is to ensure to restrict making an entry into ERROR_STATS in case of no matching task_name available from TASK_RUN_STATS
 
            {%- endset -%}
            {%- do run_query(insert_dbt_results_query) -%}
 
                   
        -- Call the macro to update status to 'Failed' in task run stats and job run stats
        {% set update_task_run_stats_query %}
        UPDATE {{ source('helix_analytics_de_proj_audit', 'TASK_RUN_STATS') }}
        SET
            target_count = 0,
            LOAD_END_TIME  = current_timestamp(),
            DURATION_IN_SECONDS = DATEDIFF(SECOND, LOAD_START_TIME::timestamp, LOAD_END_TIME::timestamp),
            STATUS = 'FAILED',
            ERROR_MSG = '{{ ERROR_MESSAGE }}' ,
            MODIFIED_BY = CURRENT_USER(),
            MODIFIED_DATE = CURRENT_DATE()
            WHERE STATUS = 'RUNNING' AND  TASK_NAME LIKE '%{{task_name}}%'
        {% endset %}
        {{ log("Updating task_run_stats status to 'Failed' for task: " ~ task_name, info=True) }}
        {{ run_query(update_task_run_stats_query) }}
         
 
        --updating job stats for failure jobs
        {% set update_job_run_stats_query %}
 
            UPDATE {{ source('helix_analytics_de_proj_audit', 'JOB_RUN_STATS') }}
            SET
            JOB_END_TIME  = current_timestamp(),
            STATUS = 'FAILED',
            MODIFIED_BY = CURRENT_USER(),
            MODIFIED_DATE = CURRENT_DATE()
            WHERE STATUS='RUNNING'
            AND EXECUTION_RUN_ID = '{{EXECUTION_RUN_ID}}'
            AND JOB_RUN_ID = '{{JOB_RUN_ID}}'
           
        {% endset %}
        {{ log("Updating job_run_stats status to 'Failed' for task: " ~ task_name, info=True) }}
        {{ run_query(update_job_run_stats_query) }}
 
        {%- endfor -%}
    {%- endif -%}
 
    {{ return ('') }}
 
{% endmacro %}