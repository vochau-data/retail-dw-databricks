-- Silver: san pham da lam sach, moi product_id chi 1 dong (ban moi nhat)

with ranked as (
    select
        *,
        row_number() over (
            partition by id
            order by _extracted_at desc, _ingested_at desc
        ) as rn
    from {{ ref('bronze_products') }}
    where id is not null
)

select
    cast(id as int)                               as product_id,
    trim(title)                                   as product_name,
    lower(trim(category))                         as category,
    coalesce(nullif(trim(brand), ''), 'Unknown')  as brand,
    cast(price as decimal(10, 2))                 as unit_price,
    cast(discountPercentage as decimal(5, 2))     as discount_pct,
    cast(rating as decimal(3, 2))                 as rating,
    cast(stock as int)                            as stock,
    availabilityStatus                            as availability_status,
    cast(_extracted_at as timestamp)              as extracted_at,
    _ingested_at                                  as ingested_at
from ranked
where rn = 1