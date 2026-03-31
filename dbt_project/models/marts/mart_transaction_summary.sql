-- Overall transaction summary
-- High-level metrics for the entire dataset
-- Useful for dashboards and daily reports

with transactions as (
    select * from {{ ref('stg_transactions') }}
),

summary as (
    select
        transaction_date,
        currency,
        channel,
        auth_result,

        count(*)                                as transaction_count,
        round(sum(amount), 2)                   as total_amount,
        round(avg(amount), 2)                   as avg_amount,
        round(min(amount), 2)                   as min_amount,
        round(max(amount), 2)                   as max_amount,

        -- Count by result
        count(case when is_approved then 1 end) as approved_count,
        count(case when is_declined then 1 end) as declined_count,

        -- Approval rate
        round(
            cast(count(case when is_approved then 1 end) as numeric) /
            nullif(cast(count(*) as numeric), 0) * 100,
        2)                                      as approval_rate_pct

    from transactions
    group by
        transaction_date,
        currency,
        channel,
        auth_result
)

select * from summary
order by transaction_date, total_amount desc