-- Staging model for fact_transactions
-- Materializes as a VIEW on top of the Gold table
-- Adds business-friendly column aliases and light cleaning

with source as (
    select * from {{ source('payments_gold', 'fact_transactions') }}
),

staged as (
    select
        transaction_id,
        date_id,
        card_id,
        merchant_id,

        -- Cast amount to numeric for safe calculations
        cast(amount as numeric(18,2))   as amount,
        currency,
        mcc,
        channel,
        auth_result,
        is_declined,
        location,
        country_code,
        ts_event,
        silver_processed_at,
        gold_loaded_at,

        -- Derived columns for easier downstream use
        case
            when auth_result = 'APPROVED' then true
            else false
        end                             as is_approved,

        -- Extract date parts for easier filtering
        date(ts_event)                  as transaction_date,
        extract(hour from ts_event)     as transaction_hour

    from source
    where transaction_id is not null
      and amount > 0
)

select * from staged