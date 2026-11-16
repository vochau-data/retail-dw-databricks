-- dim_date: moi dong = 1 ngay, tu 2025-01-01 den 2027-12-31
-- Surrogate key date_sk = yyyymmdd (vd 20260108), doc la hieu ngay

with dates as (
    select explode(sequence(date'2025-01-01', date'2027-12-31', interval 1 day)) as full_date
)

select
    cast(date_format(full_date, 'yyyyMMdd') as int) as date_sk,
    full_date,
    year(full_date)                                 as year,
    quarter(full_date)                              as quarter,
    month(full_date)                                as month,
    date_format(full_date, 'MMMM')                  as month_name,
    date_format(full_date, 'yyyy-MM')               as year_month,
    dayofweek(full_date)                            as day_of_week,   -- 1 = Chu nhat ... 7 = Thu bay
    date_format(full_date, 'EEEE')                  as day_name,
    dayofweek(full_date) in (1, 7)                  as is_weekend
from dates