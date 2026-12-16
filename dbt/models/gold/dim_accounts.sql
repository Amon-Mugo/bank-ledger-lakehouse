--Builds the gold account dimension, one row per account, from the current SCD2 version (is_current)

SELECT
    account_id,
    customer_id,
    product_type,
    branch_code,
    currency,
    status,
    overdraft_limit,
    opened_at,
    account_tier,
    is_deleted
from {{ source('silver', 'accounts') }}
where is_current