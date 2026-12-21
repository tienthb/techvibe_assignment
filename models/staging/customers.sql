{{ config(
  materialized='table',
)}}

select
  id,
  case when first_name is not null then '****' end as first_name,
  case when last_name is not null then '****' end as last_name,
  regexp_replace(email, '^[^@]+(@[^@]+)$', '****\1') as email,
	regexp_replace(phone, '[0-9]', '#', 'g') as phone,
  created_at,
  updated_at,
  is_test
from {{ source('raw', 'customers') }}