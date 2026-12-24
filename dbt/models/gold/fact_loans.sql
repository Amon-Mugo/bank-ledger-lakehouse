--Builds the gold loan portfolio table, one row per loan, from the current SCD2 version (is_current)
--Carries the current measures (outstanding, days_past_due) alongside the loan terms
--Adds is_delinquent (days past due above 0) as a ready-made flag for portfolio-at-risk reporting
select
    loan_id,
    customer_id,
    account_id,
    principal,
    interest_rate,
    tenor_months,
    disbursed_at,
    status,
    days_past_due,
    days_past_due > 0 as is_delinquent,
    outstanding
from {{ source('silver', 'loans') }}
where is_current