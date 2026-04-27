with base as (
    select * from {{ ref('stg_ticker_metrics') }}
),

enriched as (
    select
        window_start,
        window_end,
        product_id,
        avg_price,
        min_price,
        max_price,
        avg_spread,
        avg_volume_24h,
        price_range,

        avg_price - lag(avg_price) over (
            partition by product_id
            order by window_start
        ) as price_change,

        round(avg_spread / nullif(avg_price, 0) * 100, 6) as spread_pct,

        round(price_range / nullif(avg_price, 0) * 100, 4) as volatility_pct,

        inserted_at
    from base
)

select * from enriched
