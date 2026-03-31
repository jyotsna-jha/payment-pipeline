-- Daily settlement report
-- Shows total revenue, transaction counts, and decline rates
-- per merchant per currency per day
-- This powers the settlement CSV report

with settlements as (
    select * from {{ ref('stg_settlements') }}
),

dates as (
    select * from {{ source('payments_gold', 'dim_date') }}
),

merchants as (
    select * from {{ ref('stg_dim_merchant') }}
),

final as (
    select
        d.full_date                             as settlement_date,
        d.year,
        d.month,
        d.day,
        s.merchant_id,
        s.currency,
        s.total_amount,
        s.transaction_count,
        s.approved_count,
        s.declined_count,
        s.decline_rate_pct,

        -- Fee estimate: 2.5% of approved amount
        round(
            s.total_amount *
            (cast(s.approved_count as numeric) /
             nullif(cast(s.transaction_count as numeric), 0)) *
            0.025,
        2)                                      as estimated_fees,

        m.days_active                           as merchant_days_active,
        current_timestamp                       as report_generated_at

    from settlements s
    left join dates    d on s.date_id    = d.date_id
    left join merchants m on s.merchant_id = m.merchant_id
)

select * from final
order by settlement_date, total_amount desc