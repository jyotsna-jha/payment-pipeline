-- Custom test: positive_amount
-- Fails if any amount is 0 or negative
-- Used on stg_transactions.amount and stg_settlements.total_amount

{{ config(severity='error') }}

select
    transaction_id,
    amount
from {{ ref('stg_transactions') }}
where amount <= 0