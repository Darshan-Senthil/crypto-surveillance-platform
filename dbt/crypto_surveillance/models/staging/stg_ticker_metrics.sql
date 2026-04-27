with source as (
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
        inserted_at
    from ticker_metrics
    where avg_price is not null
      and product_id is not null
),

cleaned as (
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
        window_end - window_start as window_duration,
        inserted_at
    from source
)

select * from cleaned
