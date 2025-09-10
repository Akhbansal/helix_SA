
{% macro update_post_data_load_batch_run_stats(batch_name,status) %}

        {{ log("Auditing Entries for BATCH_RUN_STATS after batch run..... ", info=True) }}       
        {% set query %}
        UPDATE {{ source('helix_analytics_de_proj_audit', 'BATCH_RUN_STATS') }} t2 -- table details in sources.yml

        SET 
        BATCH_END_TIME  = current_timestamp(),
        STATUS = '{{status}}',
        MODIFIED_BY = CURRENT_USER(),
        MODIFIED_DATE = CURRENT_DATE()
         FROM (
            with batch_dtls_cte AS (
                SELECT distinct batch_id as batch_id from 
                {{ source('helix_analytics_de_proj_audit', 'BATCH_METADATA') }}
        
                    where batch_name = '{{ batch_name }}'
            )
            select * from batch_dtls_cte
         ) as t1
        
         WHERE t2.batch_id = t1.batch_id and status='RUNNING';
        {% endset %}

    {{ log("Running query to update batch run stats...", info=True) }}

    {% do run_query(query) %}

    {{ log("Query executed successfully.", info=True) }}
    
{% endmacro %}