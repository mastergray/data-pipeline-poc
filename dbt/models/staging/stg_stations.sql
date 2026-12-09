{# ISO dates in the snapshot paths sort chronologically. A full rebuild uses
   the latest station snapshot for every observation, including historical ones. #}
{% set snapshots = run_query("select max(file) from glob('s3://lake/raw/reference/stations/snapshot_date=*/stations.parquet')") %}
{% if execute and snapshots.rows[0][0] %}
select station_id, name, latitude, longitude, network
from read_parquet('{{ snapshots.rows[0][0] | replace("'", "''") }}')
{% elif execute %}
{{ exceptions.raise_compiler_error("A station snapshot is required") }}
{% else %}
select null::varchar as station_id where false
{% endif %}
