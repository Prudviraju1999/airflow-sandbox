
  
    

  create  table "airflow_metadata"."analytics_marts"."dim_location__dbt_tmp"
  
  
    as
  
  (
    with src as (
    select
        address__address as home_address,
        address__city as home_city,
        address__state as home_state,
        address__state_code as home_state_code,
        address__postal_code as home_postal_code,
        address__country as home_country,
        current_timestamp as load_timestamp
    from "airflow_metadata"."raw_api"."users"
),
ranked as (
    select
        md5(concat(home_address, '|', home_city, '|', home_state, '|', home_country)) as location_key,
        home_address,
        home_city,
        home_state,
        home_state_code,
        home_postal_code,
        home_country,
        load_timestamp,
        row_number() over (
            partition by home_address, home_city, home_state, home_country
            order by load_timestamp desc
        ) as rn
    from src
    where home_address is not null
)

select
    location_key,
    home_address,
    home_city,
    home_state,
    home_state_code,
    home_postal_code,
    home_country,
    load_timestamp
from ranked
where rn = 1
  );
  