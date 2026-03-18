from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)

settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
t_env = StreamTableEnvironment.create(
    stream_execution_environment=env,
    environment_settings=settings
)

source_ddl = """
CREATE TABLE green_trips (
    lpep_pickup_datetime VARCHAR,
    lpep_dropoff_datetime VARCHAR,
    PULocationID INT,
    DOLocationID INT,
    passenger_count DOUBLE,
    trip_distance DOUBLE,
    tip_amount DOUBLE,
    total_amount DOUBLE,
    event_timestamp AS TO_TIMESTAMP(lpep_pickup_datetime, 'yyyy-MM-dd HH:mm:ss'),
    WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'green-trips',
    'properties.bootstrap.servers' = 'redpanda:29092',
    'properties.group.id' = 'q5-green-trips',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
)
"""

sink_ddl = """
CREATE TABLE q5_session_window (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    pulocationid INT,
    num_trips BIGINT,
    PRIMARY KEY (window_start, window_end, pulocationid) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/postgres',
    'table-name' = 'q5_session_window',
    'driver' = 'org.postgresql.Driver',
    'username' = 'postgres',
    'password' = 'postgres'
)
"""

insert_sql = """
INSERT INTO q5_session_window
SELECT
    window_start,
    window_end,
    PULocationID,
    COUNT(*) AS num_trips
FROM TABLE(
    SESSION(
        TABLE green_trips PARTITION BY PULocationID,
        DESCRIPTOR(event_timestamp),
        INTERVAL '5' MINUTES
    )
)
GROUP BY window_start, window_end, PULocationID
"""

t_env.execute_sql(source_ddl)
t_env.execute_sql(sink_ddl)
t_env.execute_sql(insert_sql).wait()