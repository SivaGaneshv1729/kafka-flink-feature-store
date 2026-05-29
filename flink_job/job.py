from pyflink.table import EnvironmentSettings, TableEnvironment

def main():
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)
    t_env.get_config().get_configuration().set_string(
        "pipeline.jars",
        "file:///opt/flink/lib/flink-sql-connector-kafka-1.17.1.jar"
    )
    t_env.get_config().get_configuration().set_string(
        "pipeline.name", "RealTime-Feature-Pipeline"
    )

    t_env.execute_sql("""
        CREATE TABLE user_events (
            user_id STRING,
            content_id STRING,
            event_type STRING,
            dwell_time_ms BIGINT,
            `timestamp` STRING,
            event_time AS TO_TIMESTAMP(`timestamp`, 'yyyy-MM-dd''T''HH:mm:ss''Z'''),
            WATERMARK FOR event_time AS event_time - INTERVAL '30' SECONDS
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'user-events',
            'properties.bootstrap.servers' = 'kafka:29092',
            'properties.group.id' = 'flink-feature-job',
            'scan.startup.mode' = 'earliest-offset',
            'format' = 'json'
        )
    """)

    t_env.execute_sql("""
        CREATE TABLE content_metadata (
            content_id STRING,
            category STRING,
            creator_id STRING,
            publish_timestamp STRING,
            `timestamp` STRING,
            metadata_time AS TO_TIMESTAMP(`timestamp`, 'yyyy-MM-dd''T''HH:mm:ss''Z'''),
            WATERMARK FOR metadata_time AS metadata_time - INTERVAL '1' SECOND,
            PRIMARY KEY (content_id) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'content-metadata',
            'properties.bootstrap.servers' = 'kafka:29092',
            'key.format' = 'raw',
            'value.format' = 'json'
        )
    """)

    t_env.execute_sql("""
        CREATE TABLE feature_store (
            entity_id STRING,
            feature_name STRING,
            feature_value STRING,
            computed_at STRING,
            PRIMARY KEY (entity_id, feature_name) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'feature-store',
            'properties.bootstrap.servers' = 'kafka:29092',
            'key.format' = 'json',
            'value.format' = 'json'
        )
    """)

    t_env.execute_sql("""
        CREATE TABLE pipeline_metrics (
            metric_name STRING,
            metric_value STRING,
            computed_at STRING,
            PRIMARY KEY (metric_name) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'pipeline-metrics',
            'properties.bootstrap.servers' = 'kafka:29092',
            'key.format' = 'json',
            'value.format' = 'json'
        )
    """)

    statement_set = t_env.create_statement_set()

    statement_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT
            user_id AS entity_id,
            'click_rate' AS feature_name,
            CAST(
                CASE WHEN COUNT(*) = 0 THEN 0.0 ELSE SUM(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) / COUNT(*) END
                AS STRING
            ) AS feature_value,
            DATE_FORMAT(TUMBLE_END(event_time, INTERVAL '1' HOUR), 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_events
        GROUP BY
            user_id,
            TUMBLE(event_time, INTERVAL '1' HOUR)
    """)

    statement_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT
            user_id AS entity_id,
            'avg_dwell_time' AS feature_name,
            CAST(
                CASE WHEN COUNT(*) = 0 THEN 0 ELSE AVG(dwell_time_ms) END
                AS STRING
            ) AS feature_value,
            DATE_FORMAT(TUMBLE_END(event_time, INTERVAL '1' HOUR), 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_events
        GROUP BY
            user_id,
            TUMBLE(event_time, INTERVAL '1' HOUR)
    """)

    statement_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT
            content_id AS entity_id,
            'engagement_rate' AS feature_name,
            CAST(
                CASE WHEN SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END) = 0 THEN 0.0
                     ELSE SUM(CASE WHEN event_type IN ('like', 'share') THEN 1 ELSE 0 END) /
                          SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END)
                END
                AS STRING
            ) AS feature_value,
            DATE_FORMAT(HOP_END(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE), 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_events
        GROUP BY
            content_id,
            HOP(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE)
    """)

    statement_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT
            CONCAT(u.user_id, ':', c.category) AS entity_id,
            'category_affinity_score' AS feature_name,
            CAST(
                COUNT(*) AS STRING
            ) AS feature_value,
            DATE_FORMAT(TUMBLE_END(u.event_time, INTERVAL '1' HOUR), 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_events AS u
        JOIN content_metadata FOR SYSTEM_TIME AS OF u.event_time AS c
          ON u.content_id = c.content_id
        GROUP BY
            u.user_id,
            c.category,
            TUMBLE(u.event_time, INTERVAL '1' HOUR)
    """)

    statement_set.add_insert_sql("""
        INSERT INTO pipeline_metrics
        SELECT
            'late_events_dropped' AS metric_name,
            CAST(COUNT(*) AS STRING) AS metric_value,
            DATE_FORMAT(MAX(event_time), 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_events
        WHERE event_time < CURRENT_WATERMARK(event_time)
        GROUP BY TUMBLE(PROCTIME(), INTERVAL '1' MINUTE)
    """)

    statement_set.add_insert_sql("""
        INSERT INTO pipeline_metrics
        SELECT
            'watermark_lag_seconds' AS metric_name,
            CAST(
                TIMESTAMPDIFF(SECOND, CURRENT_WATERMARK(event_time), MAX(event_time))
                AS STRING
            ) AS metric_value,
            DATE_FORMAT(MAX(event_time), 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_events
        GROUP BY TUMBLE(PROCTIME(), INTERVAL '1' MINUTE)
    """)

    print("Submitting Flink Job to cluster...")
    statement_set.execute()


if __name__ == '__main__':
    main()
