{{ config(meta={'parquet_sort': ['gtfs_ride_id', 'stop_sequence']}) }}

-- Materialized so DuckDB joins trips to stop_times before stops. Otherwise its
-- join reordering can join trips to stops on date alone, exploding the rows.
with active_stop_times as materialized (
    select
        stop_times.date,
        stop_times.trip_id,
        stop_times.stop_id,
        stop_times.arrival_time,
        stop_times.departure_time,
        stop_times.stop_sequence,
        stop_times.pickup_type,
        stop_times.drop_off_type,
        stop_times.shape_dist_traveled
    from {{ ref('int_gtfs_active_trips') }} as trips
    inner join {{ ref('stg_gtfs_stop_times') }} as stop_times
        on stop_times.date = trips.date
        and stop_times.trip_id = trips.trip_id
)

select
    cast(stop_times.date as varchar) || ':' || cast(stop_times.trip_id as varchar)
        || ':' || cast(stop_times.stop_sequence as varchar) as id,
    cast(stops.date as varchar) || ':' || cast(stops.stop_code as varchar) as gtfs_stop_id,
    cast(stop_times.date as varchar) || ':' || cast(stop_times.trip_id as varchar) as gtfs_ride_id,
    stop_times.arrival_time,
    stop_times.departure_time,
    cast(stop_times.stop_sequence as integer) as stop_sequence,
    cast(stop_times.pickup_type as integer) as pickup_type,
    cast(stop_times.drop_off_type as integer) as drop_off_type,
    cast(stop_times.shape_dist_traveled as integer) as shape_dist_traveled,
    stop_times.date as __partition_date
from active_stop_times as stop_times
inner join {{ ref('stg_gtfs_stops') }} as stops
    on stops.date = stop_times.date
    and stops.stop_id = stop_times.stop_id
