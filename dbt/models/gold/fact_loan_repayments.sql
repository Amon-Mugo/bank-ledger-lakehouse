--Builds the gold repayment fact, one row per repayment_id, keeping the latest ingested copy if duplicates exist
--Adds paid_date so daily collections reporting is simple
--Keeps loan_id as the key to fact_loans




with ranked_repayments as (

    select
        repayment_id,
        loan_id,
        paid_at,
        cast(paid_at as date) as paid_date,
        amount,
        row_number() over (
            partition by repayment_id
            order by _ingested_at desc
        ) as row_num
    from {{ source('silver', 'loan_repayments') }}

)

select
    repayment_id,
    loan_id,
    paid_at,
    paid_date,
    amount
from ranked_repayments
where row_num = 1