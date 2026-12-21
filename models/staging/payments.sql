{{ config(
  materialized='view'
)}}

select * from {{ ref('cdc_payments') }}
where op != 'd'