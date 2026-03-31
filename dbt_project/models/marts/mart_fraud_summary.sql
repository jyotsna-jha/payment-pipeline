-- Fraud signals summary report
-- Aggregates fraud by category, merchant, and currency
-- This powers the fraud alerts CSV report

with fraud as (
    select * from {{ ref('stg_fraud_signals') }}
),

final as (
    select
        fraud_category,
        rejection_reason,
        merchant_id,
        currency,
        count(*)                                as flagged_count,
        round(sum(amount), 2)                   as total_flagged_amount,
        round(avg(amount), 2)                   as avg_flagged_amount,
        round(min(amount), 2)                   as min_flagged_amount,
        round(max(amount), 2)                   as max_flagged_amount,
        min(flagged_at)                         as first_flagged_at,
        max(flagged_at)                         as last_flagged_at,
        current_timestamp                       as report_generated_at

    from fraud
    group by
        fraud_category,
        rejection_reason,
        merchant_id,
        currency
)

select * from final
order by flagged_count desc, total_flagged_amount desc