from pyflink.table import EnvironmentSettings, TableEnvironment

def main():
    # Setup Table Environment
    env_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(env_settings)

    # Set Kafka connector jar
    t_env.get_config().get_configuration().set_string(
        "pipeline.jars",
        "file:///opt/flink/lib/flink-sql-connector-kafka-1.17.1.jar"
    )
    t_env.get_config().get_configuration().set_string(
        "pipeline.name", "RealTime-Feature-Pipeline"
    )

    # 1. user-events Source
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

    # 2. content-metadata Lookup (Upsert Kafka)
    t_env.execute_sql("""
        CREATE TABLE content_metadata (
            content_id STRING,
            category STRING,
            creator_id STRING,
            publish_timestamp STRING,
            kafka_time TIMESTAMP(3) METADATA FROM 'timestamp',
            WATERMARK FOR kafka_time AS kafka_time - INTERVAL '1' MINUTE,
            PRIMARY KEY (content_id) NOT ENFORCED
        ) WITH (
            'connector' = 'upsert-kafka',
            'topic' = 'content-metadata',
            'properties.bootstrap.servers' = 'kafka:29092',
            'key.format' = 'raw',
            'value.format' = 'json'
        )
    """)

    # 3. feature-store Sink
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

    statement_set = t_env.create_statement_set()

    # Feature 1: User click_rate & avg_dwell_time (1-hour Tumbling Window)
    statement_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT 
            user_id AS entity_id,
            'user_stats' AS feature_name,
            CAST(
                JSON_OBJECT(
                    'click_rate' VALUE 
                        CAST(SUM(CASE WHEN event_type = 'click' THEN 1 ELSE 0 END) AS DOUBLE) / 
                        NULLIF(COUNT(*), 0),
                    'avg_dwell_time' VALUE AVG(dwell_time_ms)
                ) AS STRING
            ) AS feature_value,
            DATE_FORMAT(TUMBLE_END(event_time, INTERVAL '1' HOUR), 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_events
        GROUP BY 
            user_id,
            TUMBLE(event_time, INTERVAL '1' HOUR)
    """)

    # Feature 2: Content engagement_rate (15-min Sliding Window, 5-min slide)
    statement_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT 
            content_id AS entity_id,
            'engagement_rate' AS feature_name,
            CAST(
                CAST(SUM(CASE WHEN event_type IN ('like', 'share') THEN 1 ELSE 0 END) AS DOUBLE) / 
                NULLIF(SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END), 0)
            AS STRING) AS feature_value,
            DATE_FORMAT(HOP_END(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE), 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_events
        GROUP BY 
            content_id,
            HOP(event_time, INTERVAL '5' MINUTE, INTERVAL '15' MINUTE)
    """)

    # Feature 3: category_affinity_score (Stream-Table Join + Window)
    statement_set.add_insert_sql("""
        INSERT INTO feature_store
        SELECT 
            u.user_id || ':' || c.category AS entity_id,
            'category_affinity_score' AS feature_name,
            CAST(COUNT(*) AS STRING) AS feature_value,
            DATE_FORMAT(TUMBLE_END(u.event_time, INTERVAL '1' HOUR), 'yyyy-MM-dd''T''HH:mm:ss''Z''') AS computed_at
        FROM user_events u
        JOIN content_metadata FOR SYSTEM_TIME AS OF u.event_time AS c
          ON u.content_id = c.content_id
        GROUP BY 
            u.user_id,
            c.category,
            TUMBLE(u.event_time, INTERVAL '1' HOUR)
    """)

    # Execute all pipelines in a single Flink job
    print("Submitting Flink Job to cluster...")
    statement_set.execute()

if __name__ == '__main__':
    main()
