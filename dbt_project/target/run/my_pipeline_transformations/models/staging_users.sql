
  create view "airflow_metadata"."analytics_marts"."staging_users__dbt_tmp"
    
    
  as (
    with source_users as (
    select * from "airflow_metadata"."raw_api"."users"
)

select
    id as user_id,
    first_name,
    last_name,
    concat(first_name, ' ', last_name) as full_name,
    email,
    username,
    gender,
    age,
    phone,
    birth_date::date as birth_date,
    blood_group,
    height,
    weight,
    eye_color,
    hair__color as hair_color,
    company__department as company_department,
    company__name as company_name,
    company__title as company_title,
    company__address__address as company_address,
    company__address__city as company_city,
    company__address__state as company_state,
    company__address__state_code as company_state_code,
    company__address__postal_code as company_postal_code,
    company__address__country as company_country,
    address__address as home_address,
    address__city as home_city,
    address__state as home_state,
    address__state_code as home_state_code,
    address__postal_code as home_postal_code,
    address__country as home_country,
    current_timestamp as load_timestamp
from source_users
where id is not null
  );