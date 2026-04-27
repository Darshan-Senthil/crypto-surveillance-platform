with base as (
    select * from {{ ref('fct_price_metrics') }}
),

daily as (
    select
        date_trunc('day', window_start)           as trade_date,
        product_id,
        round(avg(avg_price), 2)                  as daily_avg_price,
        min(min_price)                            as daily_low,
        max(max_price)                            as daily_high,
        round(max(max_price) - min(min_price), 2) as daily_range,
        round(avg(avg_spread), 4)                 as avg_spread,
        round(avg(volatility_pct), 4)             as avg_volatility_pct,
        count(*)                                  as window_count
    from base
    group by 1, 2
)

select * from daily
