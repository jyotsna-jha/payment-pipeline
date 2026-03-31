-- Staging model for fact_fraud_signals

with source as (
    select * from {{ source('payments_gold', 'fact_fraud_signals') }}
),

staged as (
    select
        id                                      as fraud_signal_id,
        transaction_id,
        card_hash,
        merchant_id,
        cast(amount as numeric(18,2))           as amount,
        currency,
        rejection_reason,
        flagged_at,
        gold_loaded_at,

        -- Categorize fraud type
        case rejection_reason
            when 'HIGH_AMOUNT'           then 'Amount Threshold'
            when 'BLACKLISTED_MERCHANT'  then 'Merchant Risk'
            when 'INVALID_CURRENCY'      then 'Data Quality'
            when 'SCHEMA_VALIDATION_FAILED' then 'Data Quality'
            else 'Other'
        end                                     as fraud_category

    from source
    where transaction_id is not null
)

select * from staged