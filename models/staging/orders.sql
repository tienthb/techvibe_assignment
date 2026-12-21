{{ config(
  materialized='view'
)}}

select * from {{ ref('cdc_orders') }}
where op != 'd'