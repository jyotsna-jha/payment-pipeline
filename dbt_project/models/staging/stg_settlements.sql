-- Staging model for fact_settlement_daily

with source as (
    select * from {{ source('payments_gold', 'fact_settlement_daily') }}
),

staged as (
    select
        id                                      as settlement_id,
        date_id,
        merchant_id,
        currency,
        cast(total_amount as numeric(18,2))     as total_amount,
        transaction_count,
        approved_count,
        declined_count,
        gold_loaded_at,

        -- Derived: decline rate percentage
        case
            when transaction_count > 0
            then round(
                cast(declined_count as numeric) /
                cast(transaction_count as numeric) * 100,
            2)
            else 0
        end                                     as decline_rate_pct

    from source
)

select * from staged