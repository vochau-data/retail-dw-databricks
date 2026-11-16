-- Test SCD2: moi customer_id / product_id chi duoc co DUNG 1 dong is_current = true
-- Test PASS khi cau query nay tra ve 0 dong

select 'customer' as dim, customer_id as business_key, count(*) as so_ban_hien_tai
from {{ ref('dim_customer') }}
where is_current
group by customer_id
having count(*) > 1

union all

select 'product', product_id, count(*)
from {{ ref('dim_product') }}
where is_current
group by product_id
having count(*) > 1