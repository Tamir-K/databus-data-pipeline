{% materialization external_dataset, adapter="duckdb" %}

  {%- set language = model['language'] -%}
  {%- set day = build_date() -%}
  {%- set day_path = day.replace('-', '/') -%}
  {%- set target_relation = this.incorporate(type='view') -%}
  {%- set temp_relation = make_intermediate_relation(this.incorporate(type='table'), suffix='__dbt_tmp') -%}
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set partition_column = config.get('partition_date_column', '__partition_date') -%}
  {%- set location = adapter.external_root() ~ '/' ~ this.identifier -%}
  {%- set file_location = location ~ '/' ~ day_path ~ '.parquet' -%}
  {#- A wildcard forces DuckDB to actually check S3; glob on a literal S3 path returns it unconditionally. -#}
  {%- set exists_pattern = location ~ '/' ~ day_path ~ '[.]parquet' -%}
  {%- set overwrite = flags.FULL_REFRESH or var('overwrite', false) -%}
  {%- set destination_exists = false -%}

  {%- if execute -%}
    {%- set exists_sql -%}
      select count(*) from glob('{{ adapter.escape_sql_string(exists_pattern) }}')
    {%- endset -%}
    {%- set exists_result = run_query(exists_sql) -%}
    {%- set destination_exists = exists_result.columns[0].values()[0] > 0 -%}
  {%- endif -%}

  {{ drop_relation_if_exists(temp_relation) }}
  {{ drop_relation_if_exists(existing_relation) }}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if destination_exists and not overwrite %}
    {% call statement('main', language='sql') -%}
      create or replace view {{ target_relation }} as (
        select * from read_parquet('{{ adapter.escape_sql_string(file_location) }}')
      )
    {%- endcall %}
  {% else %}
    {% call statement('create_table', language=language) -%}
      {{ create_table_as(False, temp_relation, compiled_code, language, table_options='') }}
    {%- endcall %}

    {%- if execute -%}
      {%- set validate_sql -%}
        select
          count(*) filter (
            where "{{ partition_column }}" is null
              or cast("{{ partition_column }}" as date) <> date '{{ day }}'
          ) as invalid_count
        from {{ temp_relation }}
      {%- endset -%}
      {%- set validate_result = run_query(validate_sql) -%}
      {%- set invalid_count = validate_result.columns[0].values()[0] -%}
      {%- if invalid_count | int > 0 -%}
        {{ exceptions.raise_compiler_error(
            model.name ~ " produced " ~ invalid_count ~ " rows outside build_date " ~ day
        ) }}
      {%- endif -%}
    {%- endif -%}

    {%- set temp_file = 'target/' ~ this.identifier ~ '__dbt_tmp.parquet' -%}
    {% call statement('write_temp', language='sql') -%}
      copy (
        select * exclude ("{{ partition_column }}")
        from {{ temp_relation }}
      ) to '{{ adapter.escape_sql_string(temp_file) }}'
      (FORMAT PARQUET, COMPRESSION ZSTD)
    {%- endcall %}

    {%- if '://' not in file_location -%}
      {%- set ns = namespace(path='') -%}
      {%- set absolute = location.startswith('/') -%}
      {%- for part in (location ~ '/' ~ day_path[0:7]).split('/') -%}
        {%- if part -%}
          {%- if ns.path == '' -%}
            {%- set ns.path = ('/' if absolute else '') ~ part -%}
          {%- else -%}
            {%- set ns.path = ns.path ~ '/' ~ part -%}
          {%- endif -%}
          {% call statement('mkdir_' ~ loop.index, language='sql') -%}
            copy (select 1 as x, null as k where false)
            to '{{ adapter.escape_sql_string(ns.path) }}'
            (FORMAT PARQUET, PARTITION_BY (k), OVERWRITE_OR_IGNORE 1)
          {%- endcall %}
        {%- endif -%}
      {%- endfor -%}
    {%- endif -%}

    {% set sort_columns = config.get('meta', {}).get('parquet_sort', []) %}
    {% call statement('promote', language='sql') -%}
      copy (
        select * from read_parquet('{{ adapter.escape_sql_string(temp_file) }}')
        {% if sort_columns and env_var('DATABUS_SORT_PARQUET', '0') == '1' %}
          order by {% for column in sort_columns %}{{ adapter.quote(column) }}{% if not loop.last %}, {% endif %}{% endfor %}
        {% endif %}
      ) to '{{ adapter.escape_sql_string(file_location) }}'
      (FORMAT PARQUET, COMPRESSION ZSTD)
    {%- endcall %}

    {% call statement('main', language='sql') -%}
      create or replace view {{ target_relation }} as (
        select * from read_parquet('{{ adapter.escape_sql_string(file_location) }}')
      )
    {%- endcall %}

    {{ drop_relation_if_exists(temp_relation) }}
  {% endif %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {% do adapter.commit() %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
