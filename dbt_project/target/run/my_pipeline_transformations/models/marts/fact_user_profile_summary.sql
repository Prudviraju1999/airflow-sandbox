
  
    

  create  table "airflow_metadata"."analytics_marts"."fact_user_profile_summary__dbt_tmp"
  
  
    as
  
  (
    with users as (
    select * from "airflow_metadata"."analytics_marts"."staging_users"
),
company_dim as (
    select * from "airflow_metadata"."analytics_marts"."dim_company"
),
location_dim as (
    select * from "airflow_metadata"."analytics_marts"."dim_location"
)

select
    users.user_id as user_key,
    users.user_id,
    company_dim.company_key,
    location_dim.location_key,
    users.gender,
    users.age,
    users.company_name,
    users.company_department,
    users.company_title,
    users.company_city,
    users.company_state,
    users.company_country,
    users.home_city,
    users.home_state,
    users.home_country,
    users.load_timestamp
from users
left join company_dim
    on users.company_name = company_dim.company_name
   and users.company_department = company_dim.company_department
   and users.company_title = company_dim.company_title
left join location_dim
    on users.home_address = location_dim.home_address
   and users.home_city = location_dim.home_city
   and users.home_state = location_dim.home_state
   and users.home_country = location_dim.home_country
where users.user_id is not null
  );
  