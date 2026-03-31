-- Staging model for dim_merchant

with source as (
    select * from {{ source('payments_gold', 'dim_merchant') }}
),

staged as (
    select
        merchant_id,
        first_seen,
        last_seen,
        total_transactions,

        -- How many days has this merchant been active?
        extract(
            day from (last_seen - first_seen)
        )                               as days_active

    from source
)

select * from staged