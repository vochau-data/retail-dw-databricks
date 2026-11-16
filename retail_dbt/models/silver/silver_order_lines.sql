-- Silver: dong don hang. 1 dong = 1 dong trong 1 don hang (grain cua fact_sales)
-- Luu y: DummyJSON khong co ngay dat hang va cua hang -> GIA LAP co dinh theo order_id

with latest_carts as (
    select *
    from (
        select
            *,
            row_number() over (
                partition by id
                order by _extracted_at desc, _ingested_at desc
            ) as rn
        from {{ ref('bronze_carts') }}
        where id is not null
    )
    where rn = 1
),

exploded as (
    -- LATERAL VIEW posexplode: bung mang products thanh tung dong
    -- va tra them vi tri (line_pos = 0, 1, 2...) cua tung san pham trong mang
    select
        cast(c.id as int)        as order_id,
        cast(c.userId as int)    as customer_id,
        t.line_pos,
        t.line,
        c._extracted_at,
        c._ingested_at
    from latest_carts c
    lateral view posexplode(c.products) t as line_pos, line
)

select
    order_id,
    line_pos + 1                                          as line_number,  -- so thu tu dong trong don: 1, 2, 3...
    customer_id,
    cast(line.id as int)                                  as product_id,
    pmod(order_id, 5) + 1                                 as store_id,     -- gia lap: 5 cua hang
    date_add(date'2026-01-01', pmod(order_id * 7, 300))   as order_date,   -- gia lap trong nam 2026
    cast(line.quantity as int)                            as quantity,
    cast(line.price as decimal(10, 2))                    as unit_price,
    cast(line.total as decimal(12, 2))                    as gross_amount,
    cast(line.discountPercentage as decimal(5, 2))        as discount_pct,
    cast(line.discountedTotal as decimal(12, 2))          as net_amount,
    cast(_extracted_at as timestamp)                      as extracted_at,
    _ingested_at                                          as ingested_at
from exploded