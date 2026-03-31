# Fraud Detection Rules

## Rule 1: High Amount

**Trigger:** `amount > 10,000`
**Applies to:** All merchants, all currencies
**Action:** Route to `payments.deadletter`, record in `fact_fraud_signals`
**Rejection reason:** `HIGH_AMOUNT`

**Example:**

```json
{"transaction_id": "TXN123", "amount": 15420.00, "currency": "USD"}
→ FLAGGED: HIGH_AMOUNT
```

## Rule 2: Blacklisted Merchant

**Trigger:** `merchant_id IN (M00666, M00999, M00777, M00111, M00222)`
**Applies to:** Any transaction amount
**Action:** Route to `payments.deadletter`
**Rejection reason:** `BLACKLISTED_MERCHANT`

**Blacklist file:** `data/blacklist/blacklisted_merchants.csv`

## Rule 3: Invalid Currency

**Trigger:** `currency NOT IN (USD, EUR, GBP, INR, AED, SGD, JPY, CAD, AUD, CHF)`
**Action:** Route to `payments.deadletter`
**Rejection reason:** `INVALID_CURRENCY`

## Rule 4: Schema Validation

**Trigger:** Any of these fields is NULL:

- transaction_id
- card_hash
- merchant_id
- amount
- currency

**Action:** Route to `payments.deadletter`
**Rejection reason:** `SCHEMA_VALIDATION_FAILED`

## Rules NOT yet implemented (future work)

| Rule         | Description                            | Complexity                        |
| ------------ | -------------------------------------- | --------------------------------- |
| Velocity     | >5 transactions per card per minute    | Requires Spark stateful streaming |
| Cross-border | Same card in 2 countries within 10 min | Requires stateful streaming       |
| Decline rate | >50% declined in last 10 attempts      | Requires windowed aggregation     |
