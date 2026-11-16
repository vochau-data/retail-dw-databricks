-- Doi soat: so dong va tong net_amount cua fact phai bang Silver
-- PASS khi tra ve 0 dong

with silver as (
    select count(*) as so_dong, round(sum(net_amount), 2) as tong_tien
    from {{ ref('silver_order_lines') }}
),
fact as (
    select count(*) as so_dong, round(sum(net_amount), 2) as tong_tien
    from {{ ref('fact_sales') }}
)
select
    silver.so_dong   as silver_so_dong,
    fact.so_dong     as fact_so_dong,
    silver.tong_tien as silver_tong_tien,
    fact.tong_tien   as fact_tong_tien
from silver cross join fact
where silver.so_dong <> fact.so_dong
   or silver.tong_tien <> fact.tong_tien