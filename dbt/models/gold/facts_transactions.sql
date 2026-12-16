--Builds the gold transaction fact, one row per txn_id, keeping the latest ingested copy if duplicates exist
--Adds txn_date so daily aggregates and partition pruning are simple
--Keeps keys (account_id) and measures (amount, balance_after) only, leaving descriptive attributes to the dimensions

with ranked_transactions as (

    select
        txn_id,
        account_id,
        txn_ts,
        cast(txn_ts as date) as txn_date,
        amount,
        currency,
        direction,
        channel,
        txn_type,
        counterparty,
        balance_after,
        status,
        reference,
        row_number() over (
            partition by txn_id
            order by _ingested_at desc
        ) as row_num
    from {{ source('silver', 'transactions') }}

)

select
    txn_id,
    account_id,
    txn_ts,
    txn_date,
    amount,
    currency,
    direction,
    channel,
    txn_type,
    counterparty,
    balance_after,
    status,
    reference
from ranked_transactions
where row_num = 1