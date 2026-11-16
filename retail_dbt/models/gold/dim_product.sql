-- dim_product: SCD Type 2 tu snapshot
-- Doi gia / danh muc / brand -> phien ban moi voi product_sk moi

with versions as (
    select
        {{ dbt_utils.generate_surrogate_key(['product_id', 'dbt_valid_from']) }} as product_sk,
        product_id,
        product_name,
        category,
        brand,
        unit_price,
        rating,
        dbt_valid_from                                               as valid_from,
        coalesce(dbt_valid_to, cast('9999-12-31' as timestamp))     as valid_to,
        dbt_valid_to is null                                         as is_current
    from {{ ref('snp_products') }}
),

unknown_member as (
    select
        '-1'                                as product_sk,
        -1                                  as product_id,
        'Unknown'                           as product_name,
        'Unknown'                           as category,
        'Unknown'                           as brand,
        cast(null as decimal(10, 2))        as unit_price,
        cast(null as decimal(3, 2))         as rating,
        cast('1900-01-01' as timestamp)     as valid_from,
        cast('9999-12-31' as timestamp)     as valid_to,
        true                                as is_current
)

select * from versions
union all
select * from unknown_member