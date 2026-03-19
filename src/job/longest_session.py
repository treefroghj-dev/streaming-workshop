from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment


def create_events_source_kafka(t_env):
    table_name = "events"
    source_ddl = f"""
        CREATE TABLE {table_name} (
            lpep_pickup_datetime BIGINT,
            lpep_dropoff_datetime BIGINT,
            PULocationID INT,
            DOLocationID INT,
            passenger_count DOUBLE,
            trip_distance DOUBLE,
            tip_amount DOUBLE,
            total_amount DOUBLE,
            event_timestamp AS TO_TIMESTAMP_LTZ(lpep_pickup_datetime, 3),
            WATERMARK FOR event_timestamp AS event_timestamp - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'green_trips',
            'properties.bootstrap.servers' = 'redpanda:29092',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json'
        )
    """
    t_env.execute_sql(source_ddl)
    return table_name


def create_session_window_sink(t_env):
    table_name = "processed_green_trips_session"
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            PULocationID INT,
            window_start TIMESTAMP(3),
            window_end TIMESTAMP(3),
            num_trips BIGINT,
            PRIMARY KEY (PULocationID, window_start, window_end) NOT ENFORCED
        ) WITH (
            'connector' = 'jdbc',
            'url' = 'jdbc:postgresql://postgres:5432/postgres',
            'table-name' = '{table_name}',
            'username' = 'postgres',
            'password' = 'postgres',
            'driver' = 'org.postgresql.Driver'
        )
    """
    t_env.execute_sql(sink_ddl)
    return table_name


def run_session_window_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10 * 1000)
    env.set_parallelism(3)

    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(
        env,
        environment_settings=settings
    )

    try:
        source_table = create_events_source_kafka(t_env)
        sink_table = create_session_window_sink(t_env)

        insert_sql = f"""
            INSERT INTO {sink_table}
            SELECT
                PULocationID,
                window_start,
                window_end,
                COUNT(*) AS num_trips
            FROM TABLE(
                SESSION(
                    TABLE {source_table},
                    DESCRIPTOR(event_timestamp),
                    INTERVAL '5' MINUTE
                )
            )
            GROUP BY
                PULocationID,
                window_start,
                window_end
        """

        t_env.execute_sql(insert_sql).wait()

    except Exception as e:
        print("Session window job failed:", str(e))


if __name__ == "__main__":
    run_session_window_job()