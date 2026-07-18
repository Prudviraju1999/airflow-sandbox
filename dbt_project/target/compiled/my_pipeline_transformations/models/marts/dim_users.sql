with src as (
    select * from "airflow_metadata"."analytics_marts"."staging_users"
)

select
    user_id as user_key,
    full_name,
    email,
    username,
    gender,
    age,
    birth_date,
    phone,
    blood_group,
    eye_color,
    hair_color,
    load_timestamp
from src
where user_id is not null