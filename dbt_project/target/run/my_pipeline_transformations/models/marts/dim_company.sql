
  
    

  create  table "airflow_metadata"."analytics_marts"."dim_company__dbt_tmp"
  
  
    as
  
  (
    with src as (
    select
        company__name as company_name,
        company__department as company_department,
        company__title as company_title,
        company__address__city as company_city,
        company__address__state as company_state,
        company__address__country as company_country,
        current_timestamp as load_timestamp
    from "airflow_metadata"."raw_api"."users"
),
ranked as (
    select
        md5(concat(company_name, '|', company_department, '|', company_title)) as company_key,
        company_name,
        company_department,
        company_title,
        company_city,
        company_state,
        company_country,
        load_timestamp,
        row_number() over (
            partition by company_name, company_department, company_title
            order by load_timestamp desc
        ) as rn
    from src
    where company_name is not null
)

select
    company_key,
    company_name,
    company_department,
    company_title,
    company_city,
    company_state,
    company_country,
    load_timestamp
from ranked
where rn = 1
  );
  