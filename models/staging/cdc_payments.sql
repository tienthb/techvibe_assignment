{{config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='id',
    on_schema_change='append_new_columns',
  )
}}

{{ latest_cdc(source('raw', 'cdc_payments')) }}