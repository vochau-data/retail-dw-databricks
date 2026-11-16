-- dim_customer: SCD Type 2 tu snapshot
-- Moi phien ban khach hang co surrogate key rieng = hash(customer_id, valid_from)

with versions as (
    select
        {{ dbt_utils.generate_surrogate_key(['customer_id', 'dbt_valid_from']) }} as customer_sk,
        customer_id,
        full_name,
        first_name,
        last_name,
        email,
        phone,
        gender,
        age,
                case
            when age < 25 then 'Under 25'
            when age < 35 then '25-34'
            when age < 45 then '35-44'
            when age < 55 then '45-54'
            else '55+'
        end                                                          as age_group,
        case
            when age < 25 then 1
            when age < 35 then 2
            when age < 45 then 3
            when age < 55 then 4
            else 5
        end                                                          as age_group_sort,
        city,
        state,
        country,
        dbt_valid_from                                               as valid_from,
        coalesce(dbt_valid_to, cast('9999-12-31' as timestamp))     as valid_to,
        dbt_valid_to is null                                         as is_current
    from {{ ref('snp_customers') }}
),

unknown_member as (
    select
        '-1'                                as customer_sk,
        -1                                  as customer_id,
        'Unknown'                           as full_name,
        'Unknown'                           as first_name,
        'Unknown'                           as last_name,
        cast(null as string)                as email,
        cast(null as string)                as phone,
        'Unknown'                           as gender,
        cast(null as int)                   as age,
        'Unknown'                           as age_group,
        99                                  as age_group_sort,
        'Unknown'                           as city,
        'Unknown'                           as state,
        'Unknown'                           as country,
        cast('1900-01-01' as timestamp)     as valid_from,
        cast('9999-12-31' as timestamp)     as valid_to,
        true                                as is_current
)

select * from versions
union all
select * from unknown_member