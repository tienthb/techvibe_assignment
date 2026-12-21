{{config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='id',
  )
}}

{{ latest_cdc(source('raw', 'cdc_orders')) }}