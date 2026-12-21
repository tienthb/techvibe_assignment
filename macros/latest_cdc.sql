{% macro latest_cdc(source_relation) %}
  with source as (
    select *, row_number() over (
      partition by id
      order by lsn desc, source_ts desc, kafka_offset desc, ingested_at desc
    ) as rn
    from {{ source_relation }}
    {% if is_incremental() %}
    where ingested_at >= (
      select coalesce(max(ingested_at), '1900-01-01')
      from {{ this }}
    )
    {% endif %}
  )
  , filtered as (
    select s.* exclude (rn)
    from source s
    {% if is_incremental() %}
      left join {{ this }} t
      on s.id = t.id
    {% endif %}
    where s.rn = 1
    {% if is_incremental() %}
      and (
        t.id is null
        or (s.lsn, s.source_ts, s.kafka_offset, s.ingested_at) > (t.lsn, t.source_ts, t.kafka_offset, t.ingested_at)
      )
    {% endif %}
  )
  select *
  from filtered
{% endmacro %}