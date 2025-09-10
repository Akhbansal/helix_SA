{{
    config(
        target_database='DA_HELIX_DB_TEST',
        schema='HELIX_STG',
        alias='test_cust',
        unique_key="C_CODE",
        materialized='incremental'
    )
}}

{% for record in get_data('test') %}
    {% if record.cnt > 0 %}
        {{ raise_exc(1) }}
    {% endif -%}
{% endfor %}

{% set null_chk_cnt = get_data('select count(*) from  DA_HELIX_DB_TEST.HELIX_RAW.RAW_CUSTOMER where c_code is null') %}

{% if count in null_chk_cnt > 0 %}
{{ raise_exc(1) }}
{% endif %}

print('ABCD test')
select * from DA_HELIX_DB_TEST.HELIX_STG.STG_CUSTOMER where c_code in ('60001')





