# Jaffle Shop dbt project

This dbt project turns Jaffle Shop's raw CDC events and daily customer exports
into current-state orders and payments, a customer history, and a daily revenue
mart for Finance. It runs on DuckDB.

## How to run

Requires Python 3 and the packages in `requirements.txt`. Run every command
from this directory. dbt picks up `profiles.yml` from here.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

mkdir -p outputs
python scripts/setup_db.py

python scripts/load_batch.py data/batch_1
dbt build | tee outputs/build_batch_1.log

python scripts/load_batch.py data/batch_2
dbt build | tee outputs/build_batch_2.log
```

`dbt build` runs the seed, models, snapshot and tests in dependency order.
Build after each batch, because each customer export replaces the previous one
and the snapshot can only record states it sees.

Each batch directory must contain `cdc_orders.csv`, `cdc_payments.csv` and
`customers.csv`. `setup_db.py` creates `jaffle_shop.duckdb` and the typed raw
tables if they don't exist. `load_batch.py` appends order and payment events
and replaces `raw.customers`, all in one transaction. A new column in a CSV is
added to its raw table. Rerunning a batch appends
its events again. Pass `--database <path>` to both scripts to use another
database file. If DuckDB reports a lock, close other connections to the file.

## Project structure

```
scripts/      setup_db.py, load_batch.py          raw loading
models/
  sources.yml                                     raw.cdc_orders, raw.cdc_payments, raw.customers
  staging/    cdc_orders, cdc_payments            incremental latest state per id, keeps deletes
              orders, payments                    views, exclude deleted rows
              customers                           current export, PII masked
  mart/       finance_daily_revenue               table, Finance's daily revenue
snapshots/    customers_history                   SCD2 history of the customer export
seeds/        finance_reference                   Finance's numbers (the assignment's finance_daily_revenue.csv), used by a test
macros/       latest_cdc                          shared latest-state logic for CDC models
tests/        assert_revenue_matches_finance      compares the mart with Finance
```

Every model has its own YAML file next to it with its description and tests.

- **Raw** holds data exactly as it arrived. Loading is a script rather than
  dbt seeds, so CDC batches can be appended and the customer export replaced,
  matching how the pipeline delivers them.
- **Staging** turns events into state. `cdc_orders` and `cdc_payments` hold
  the latest event per id, including delete tombstones. The `orders` and
  `payments` views drop deletes so downstream models never have to remember
  to.
- **Mart** holds business logic for consumers. `finance_daily_revenue` is a
  small table rebuilt on every run, so late updates and returns always flow
  into older dates.

## Assumptions

- **Source order.** `lsn` defines the order of changes. Events with the same
  `lsn` are replays of one change and carry the same row values.
- **Arrival order.** `ingested_at` increases as events land, so the
  incremental watermark sees every new event.
- **Batches.** Each batch is loaded once, in order, with a `dbt build` after
  each one.
- **Current status.** "Current status" means the state in the latest CDC
  event. Deleted orders and payments are excluded, and so are payments whose
  order was deleted.
- **Dates and amounts.** All timestamps are UTC, and `order_date` is the UTC
  date of the order's `created_at`. Amounts are cents in one currency and are
  reported in dollars.
- **Customers.** Each export is the full current customer table, and
  `updated_at` changes whenever a customer changes. A customer missing from the
  export isn't a test account, so their orders count as revenue.
- **PII.** Emails are well formed, so the mask always hides the local part.

## Incremental approach

`cdc_orders` and `cdc_payments` use the `latest_cdc` macro, materialized as
`incremental` with `delete+insert` on `id`.

1. **Order events.** The latest event per id is the highest
   `(lsn, source_ts, kafka_offset, ingested_at)`. `lsn` is the source's own
   change order. The other columns only break ties between replays of the
   same change, which do occur in the data.
2. **Select new events.** An incremental run reads raw events with
   `ingested_at >= max(ingested_at)` in the target. `>=` keeps events that
   share the boundary timestamp.
3. **Apply only newer state.** The newest new event per id replaces the
   target row only if its ordering tuple is greater than the stored one. A
   late, older event can't overwrite newer state.
4. **Keep deletes.** Tombstones stay in staging. Without them, an older event
   arriving after a delete would bring the row back.

After batch 2, the incremental tables match a `--full-refresh` build exactly
(3,055 orders and 3,633 payments, 0 differing rows). To check it, copy the
incremental tables, rebuild them from scratch, and compare both directions:

```bash
# after the batch 2 build
duckdb jaffle_shop.duckdb -c "create schema if not exists parity; create or replace table parity.cdc_orders as select * from staging.cdc_orders; create or replace table parity.cdc_payments as select * from staging.cdc_payments;"
dbt run --full-refresh --select cdc_orders cdc_payments
duckdb jaffle_shop.duckdb -c "select 'cdc_orders' as model, (select count(*) from (select * from parity.cdc_orders except all select * from staging.cdc_orders)) as incremental_only, (select count(*) from (select * from staging.cdc_orders except all select * from parity.cdc_orders)) as full_refresh_only union all select 'cdc_payments', (select count(*) from (select * from parity.cdc_payments except all select * from staging.cdc_payments)), (select count(*) from (select * from staging.cdc_payments except all select * from parity.cdc_payments));" | tee outputs/full_refresh_check.log
```

All four counts are 0.

### What could break it

- **Late arrivals behind the watermark.** `ingested_at` is when an event
  lands in the warehouse, so new events always have a later `ingested_at`
  than the target's maximum. If an event were ever written with an older
  `ingested_at`, an incremental run would never read it.
- **Reloading a batch.** The loader appends, so duplicate events land in raw.
  State stays correct because duplicates rank the same, but raw grows.
- **Equal ordering keys with different values.** Two different events with the
  same `lsn`, `source_ts`, `kafka_offset` and `ingested_at` can't be ordered.
  This doesn't occur in the supplied data.
- **Kafka offsets across partitions.** Offsets are only comparable within one
  partition. They're used only as a tiebreaker after `lsn` and `source_ts`.
- **Schema changes.** `payments.gateway` was added during the week, so it
  first appears in batch 2. The loader adds a new CSV column to the raw table
  as text, and `cdc_payments` uses `on_schema_change='append_new_columns'` to
  add it to the incremental table. A removed column fails the load instead.
  Payments whose latest event predates the column keep a null `gateway`. If
  the source backfilled `gateway` for old payments, only a fresh source
  snapshot would bring those values in. A full refresh can't, because the old
  events never had them.

## Customer history

`customers_history` is a dbt snapshot of `raw.customers` with the `timestamp`
strategy on `updated_at`. It assumes `updated_at` changes whenever a customer
changes. In the supplied exports it advanced for all 15 changed customers.

After both batches the snapshot has 515 rows: 500 current and 15 closed
versions. It only records the states present in each export. Changes made and
reverted between two exports are lost.

## PII

- `staging.customers` masks PII. First and last names become `****`. Emails
  keep only the domain, as in `****@example.com`. Phone digits become `#`.
  Nulls stay null. The email mask assumes valid emails. An address without
  `@` would pass through unchanged.
- The mart joins customers only for `is_test`, so it holds no PII.
- `raw.customers` and `customers_history` still hold unmasked data.
  Masking was preferred over hashing. A plain SHA-256 of an email or phone
  number can be reversed by hashing guesses.
- DuckDB has no users or grants, so anyone who can open the database file can
  read every table. Here, access control means restricting the file and the
  source CSVs. On a warehouse I'd put raw and the snapshot in a restricted
  schema and grant analysts only the masked models with dbt's `grants`
  config.

## Tests

Each model's YAML file holds its tests.

- `cdc_orders`, `cdc_payments`: `id` unique and not null, `op` and `status`
  accepted values, required columns not null on non-deleted rows.
- `orders`, `payments`, `customers`: `id` unique and not null.
- `orders.user_id` must exist in `customers`. `payments.order_id` must exist
  in `orders`. Both are warnings because the source has known gaps (see below).
- `customers_history`: at most one current row per customer.
- `finance_daily_revenue`: one row per date and payment method, no null
  measures.
- `assert_revenue_matches_finance` returns every date and payment method where
  the mart differs from `seeds/finance_reference.csv`. It's a warning so the
  build can finish, and its failing rows are the known differences below.

## Build output

`outputs/build_batch_1.log` and `outputs/build_batch_2.log` hold the build
output after each batch. Both builds finish with `PASS=38 WARN=3 ERROR=0`.
Nothing fails. The three warnings come from real gaps in the source data, so
they're configured as warnings rather than errors.

| Test | After batch 1 | After batch 2 | Why |
|---|---:|---:|---|
| `assert_revenue_matches_finance` | 31 | 4 | Rows that differ from Finance. See below. |
| `relationships_orders_user_id` | 2 | 3 | Orders whose customer is missing from the customer export. |
| `relationships_payments_order_id` | 13 | 16 | Payments whose order was deleted. |

**Finance comparison after batch 1.** All 31 rows differ, which is expected.
Finance's file reflects the final state of the app database, but batch 1 only
holds events up to 13 Apr.

- Orders from 14 to 16 Apr haven't arrived, so those rows are missing.
- Some orders from 10 to 13 Apr are returned in batch 2. Until then they
  still count as revenue, so those rows are higher than Finance's. On 10 to
  12 Apr, batch 1 is $2,168 above Finance, and orders returned in batch 2
  account for $2,236 of batch 1 revenue.

**Finance comparison after batch 2.** Only the four 13 Apr rows still differ.
These are explained in "Differences from Finance".

**Relationship tests.** These orders and payments are kept in staging. The
mart drops payments whose order was deleted, which matches Finance. It keeps
orders whose customer is missing.

## Differences from Finance

The mart applies Finance's rules. It uses the UTC date of the order's
`created_at` and the payment method. It counts only payments whose current
status is `success`. It excludes orders whose current status is `returned`,
deleted orders and orders from test customers.

For 10 to 16 Apr, 27 of 31 rows match exactly. The other 4 are all on 13 Apr.

| Payment method | Finance orders | Our orders | Finance amount | Our amount |
|---|---:|---:|---:|---:|
| bank_transfer | 52 | 42 | 1,592 | 1,461 |
| coupon | 57 | 48 | 944 | 805 |
| credit_card | 279 | 240 | 9,086 | 7,862 |
| gift_card | 40 | 30 | 1,324 | 1,059 |

Total: Finance 95,315, ours 93,556, a gap of 1,759.

**Most likely cause: missing payment events on 13 Apr.** No payment CDC event
has a `source_ts` between 09:59 and 14:00 UTC on 13 Apr. Order events continue
through that window. 66 orders created between 10:06 and 13:52 UTC that day
have no payment events at all. Payment ids run from 1 to 3,716, but only
3,633 distinct ids appear, so 83 payments never reached the warehouse. The
gap is in the source feed, not the transformation. It needs a backfill or
re-snapshot of `payments` from the source.

Two other data issues don't cause differences:

- 3 orders belong to customers missing from the customer export. Finance
  includes them, so the mart left-joins customers and only excludes customers
  known to be test accounts.
- 16 payments point to deleted orders. They're excluded with their orders.

## What I'd add next

- An alert on CDC gaps, such as no events for a table within an expected
  window, so a gap like the missing 13 Apr payments would be caught when it
  happened.
- A source freshness check on `ingested_at`.
- Tests on amounts, for example flagging negative successful payments. The
  data has one at -$39.
- A script that runs both batches and the full-refresh comparison in a fresh
  database, so parity is checked on every change.
- Access control on a warehouse that supports grants.
