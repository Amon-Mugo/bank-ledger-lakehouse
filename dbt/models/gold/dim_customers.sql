--Builds the gold customer dimension, one row per customer, using the latest change by change_ts
--Leaves out national_id, phone and email, so gold carries no direct identifiers
--Keeps full_name and dob for reporting, plus segment, kyc_status and county for analysis

with ranked_customers as (

    select
        customer_id,
        full_name,
        dob,
        county,
        segment,
        kyc_status,
        created_at,
        row_number() over (partition by customer_id
            order by change_ts desc, _ingested_at desc
        ) as row_num
    from {{ source('silver', 'customers') }}

)

select
    customer_id,
    full_name,
    dob,
    county,
    segment,
    kyc_status,
    created_at
from ranked_customers
where row_num = 1