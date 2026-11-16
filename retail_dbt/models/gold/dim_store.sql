-- dim_store: SCD Type 1 = khi cua hang doi thong tin thi GHI DE, khong giu lich su
-- incremental + merge theo store_sk: co roi -> cap nhat, chua co -> them moi

{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = 'store_sk'
) }}

with stores as (
    select
        {{ dbt_utils.generate_surrogate_key(['store_id']) }} as store_sk,
        store_id,
        store_name,
        city,
        region,
        opened_date,
        updated_at          as source_updated_at,
        current_timestamp() as dw_updated_at
    from {{ ref('stores') }}
),

unknown_member as (
    -- dong "khong xac dinh": fact se tro vao day neu khong tim thay cua hang
    select
        '-1'                    as store_sk,
        -1                      as store_id,
        'Unknown'               as store_name,
        'Unknown'               as city,
        'Unknown'               as region,
        cast(null as date)      as opened_date,
        cast(null as timestamp) as source_updated_at,
        current_timestamp()     as dw_updated_at
)

select * from stores
union all
select * from unknown_member