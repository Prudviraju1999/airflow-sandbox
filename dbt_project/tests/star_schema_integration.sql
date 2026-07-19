with fact_rows as (
    select
        user_key,
        company_key,
        location_key
    from {{ ref('fact_user_profile_summary') }}
),
users_dim as (
    select user_key
    from {{ ref('dim_users') }}
),
company_dim as (
    select company_key
    from {{ ref('dim_company') }}
),
location_dim as (
    select location_key
    from {{ ref('dim_location') }}
)
select
    f.user_key,
    f.company_key,
    f.location_key
from fact_rows f
left join users_dim u
    on f.user_key = u.user_key
left join company_dim c
    on f.company_key = c.company_key
left join location_dim l
    on f.location_key = l.location_key
where u.user_key is null
   or c.company_key is null
   or l.location_key is null
