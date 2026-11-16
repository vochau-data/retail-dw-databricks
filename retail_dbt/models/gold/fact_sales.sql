-- fact_sales: grain = 1 san pham trong 1 don hang
-- Incremental MERGE theo sales_sk:
--   * dong moi            -> INSERT (khoa luon cac surrogate key cua dim tai thoi diem nap)
--   * dong da co          -> chi UPDATE cac so do (khong doi key -> giu dung lich su SCD2)

{{ config(
    materialized = 'incremental',
    incremental_strategy = 'merge',
    unique_key = 'sales_sk',
    merge_update_columns = [
        'quantity', 'unit_price', 'gross_amount', 'discount_amount',
        'net_amount', 'source_ingested_at', 'dw_updated_at'
    ]
) }}

with order_lines as (
    select *
    from {{ ref('silver_order_lines') }}
    {% if is_incremental() %}
    -- chi lay nhung dong nap vao SAU lan chay truoc (watermark)
    where ingested_at > (
        select coalesce(max(source_ingested_at), cast('1900-01-01' as timestamp))
        from {{ this }}
    )
    {% endif %}
)

select
   
    {{ dbt_utils.generate_surrogate_key(['l.order_id', 'l.line_number']) }} as sales_sk,
    l.order_id,                                                              -- degenerate dimension
    l.line_number,
    -- cast(date_format(l.order_date, 'yyyyMMdd') as int)                      as date_sk,
    d.date_sk,                                                               -- lay key tu dim_date
    coalesce(c.customer_sk, '-1')                                            as customer_sk,
    coalesce(p.product_sk, '-1')                                             as product_sk,
    coalesce(s.store_sk, '-1')                                               as store_sk,
    l.quantity,
    l.unit_price,
    l.gross_amount,
    cast(l.gross_amount - l.net_amount as decimal(12, 2))                    as discount_amount,
    l.net_amount,
    l.ingested_at                                                            as source_ingested_at,
    current_timestamp()                                                      as dw_loaded_at,
    current_timestamp()                                                      as dw_updated_at
from order_lines l
left join {{ ref('dim_customer') }} c
       on c.customer_id = l.customer_id and c.is_current
left join {{ ref('dim_product') }} p
       on p.product_id = l.product_id and p.is_current
left join {{ ref('dim_store') }} s
       on s.store_id = l.store_id
left join {{ ref('dim_date') }} d
       on d.full_date = l.order_date