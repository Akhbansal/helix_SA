-- Model to load incremental data from DIM_ALLERGY_REACTION_HX
-- if value of materialized is 'table ' it will be a full load else it is 'incremental'
{{ log("Task Name..... :" ~ model.original_file_path, info=True) }}
{{ log("Target table name..... :" ~ this, info=True) }}

{{
    config(
        materialized="incremental",
        alias="DIM_ALLERGY_REACTION_HX",
        unique_key="HX_ALLERGY_ID_SK",
        pre_hook=["{{ get_materialization() }}"],
        post_hook=[
            "{{ update_last_updated_timestamp(this, model.original_file_path) }}"
        ],
    )
}}

with
    base as (
        select
            row_number() over (order by raw.allergy_id, raw.line) + coalesce(
                (select max(hx_allergy_id_sk) from {{ this }}), 0
            ) as hx_allergy_id_sk,
            to_char(raw.allergy_id) as native_allergy_id,
            raw.line as line,
            raw.cm_phy_owner_id as cm_phy_owner_id,
            raw.cm_log_owner_id as cm_log_owner_id,
            to_char(raw.reaction_c) as native_reaction_type_id,
            raw.delimited_line as delimited_line,
            current_timestamp as last_modified_date

        from {{ source("helix_analytics_de_proj_raw", "RAW_ALLERGY_REACT_HX") }} raw
    ),

    reaction_lookup as (
        select r.reaction_type_id_sk, r.native_reaction_type_id
        from {{ source("helix_analytics_de_proj_cdw", "DIM_ALLERGY_REACTION") }} r
    )

select
    b.hx_allergy_id_sk,
    b.native_allergy_id,
    b.line,
    b.cm_phy_owner_id,
    b.cm_log_owner_id,
    r.reaction_type_id_sk,
    b.native_reaction_type_id,
    b.delimited_line,
    b.last_modified_date

from base b
left join reaction_lookup r on r.native_reaction_type_id = b.native_reaction_type_id

{% if is_incremental() %}
    where
        b.last_modified_date
        > (select coalesce(max(t.last_modified_date), '1900-01-01') from {{ this }} t)
        and {{ get_restartability_code(var("batch_name"), var("job_name")) }}
{% endif %}
