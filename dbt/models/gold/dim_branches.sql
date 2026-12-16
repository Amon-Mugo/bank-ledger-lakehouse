with ranked_branches as (

    select
        branch_code,
        name as branch_name,
        county,
        row_number() over (
            partition by branch_code
            order by source_dt desc, _ingested_at desc
        ) as row_num
    from {{ source('silver', 'branches') }}

)

select
    branch_code,
    branch_name,
    county
from ranked_branches
where row_num = 1