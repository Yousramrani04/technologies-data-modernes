{% snapshot snap_customers_segment %}
{{ config(target_schema='snapshots', unique_key='customer_id', strategy='check', check_cols=['segment']) }}
select customer_id, segment from {{ ref('stg_customers') }}
{% endsnapshot %}
