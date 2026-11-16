-- Silver: khach hang da lam sach, moi customer_id chi 1 dong (ban moi nhat)

with ranked as (
    select
        *,
        row_number() over (
            partition by id
            order by _extracted_at desc, _ingested_at desc
        ) as rn
    from {{ ref('bronze_users') }}
    where id is not null
)

select
    cast(id as int)                        as customer_id,
    firstName                              as first_name,
    lastName                               as last_name,
    concat_ws(' ', firstName, lastName)    as full_name,
    lower(email)                           as email,
    phone,
    gender,
    cast(age as int)                       as age,
    address.city                           as city,
    address.state                          as state,
    address.country                        as country,
    cast(_extracted_at as timestamp)       as extracted_at,
    _ingested_at                           as ingested_at
from ranked
where rn = 1