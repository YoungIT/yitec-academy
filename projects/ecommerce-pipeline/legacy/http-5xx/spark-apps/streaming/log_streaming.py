#!/usr/bin/env python3
"""
Spark Streaming Job: HTTP Log Processor
Reads from Kafka, processes, and writes to HDFS
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'http-logs')
HDFS_RAW_PATH = os.getenv('HDFS_RAW_PATH', 'hdfs://namenode:9000/data/raw/http_logs')
HDFS_PROCESSED_PATH = os.getenv('HDFS_PROCESSED_PATH', 'hdfs://namenode:9000/data/processed/http_logs')
CHECKPOINT_LOCATION = os.getenv('CHECKPOINT_LOCATION', 'hdfs://namenode:9000/checkpoints/http_logs')

# Schema for HTTP log
LOG_SCHEMA = StructType([
    StructField('timestamp', TimestampType(), True),
    StructField('method', StringType(), True),
    StructField('endpoint', StringType(), True),
    StructField('status_code', IntegerType(), True),
    StructField('response_time_ms', IntegerType(), True),
    StructField('user_ip', StringType(), True),
    StructField('user_agent', StringType(), True),
    StructField('user_id', StringType(), True),
    StructField('session_id', StringType(), True),
    StructField('request_size_bytes', IntegerType(), True),
    StructField('response_size_bytes', IntegerType(), True),
    StructField('server_host', StringType(), True),
    StructField('is_error_spike', BooleanType(), True)
])


def create_spark_session():
    """Create Spark session"""
    return (SparkSession.builder
            .appName('HTTPLogStreaming')
            .master('spark://spark-master:7077')
            .config('spark.sql.streaming.checkpointLocation', CHECKPOINT_LOCATION)
            .config('spark.hadoop.fs.defaultFS', 'hdfs://namenode:9000')
            .config('spark.hadoop.dfs.client.use.datanode.hostname', 'true')
            .config('spark.executor.memory', '1g')
            .config('spark.executor.cores', '1')
            .config('spark.streaming.backpressure.enabled', 'true')
            .getOrCreate())


def read_from_kafka(spark):
    """Read streaming data from Kafka"""
    return (spark.readStream
            .format('kafka')
            .option('kafka.bootstrap.servers', KAFKA_BOOTSTRAP_SERVERS)
            .option('subscribe', KAFKA_TOPIC)
            .option('startingOffsets', 'latest')
            .option('failOnDataLoss', 'false')
            .load())


def parse_logs(df):
    """Parse JSON log data"""
    return (df
            .selectExpr('CAST(value AS STRING) as json_value')
            .withColumn('data', from_json(col('json_value'), LOG_SCHEMA))
            .select('data.*'))


def enrich_logs(df):
    """Enrich log data with derived fields"""
    return (df
            # Add error classification
            .withColumn('status_category',
                        when(col('status_code') < 400, 'success')
                        .when(col('status_code') < 500, 'client_error')
                        .otherwise('server_error'))
            # Add error flag
            .withColumn('is_error', col('status_code') >= 400)
            # Add 5xx error flag
            .withColumn('is_5xx_error', col('status_code') >= 500)
            # Add date partition columns
            .withColumn('date', to_date('timestamp'))
            .withColumn('hour', hour('timestamp'))
            .withColumn('year', year('timestamp'))
            .withColumn('month', month('timestamp'))
            .withColumn('day', dayofmonth('timestamp'))
            # Add latency category
            .withColumn('latency_category',
                        when(col('response_time_ms') < 100, 'fast')
                        .when(col('response_time_ms') < 500, 'normal')
                        .when(col('response_time_ms') < 1000, 'slow')
                        .otherwise('very_slow'))
            # Add endpoint category
            .withColumn('endpoint_category',
                        regexp_extract(col('endpoint'), r'^/api/v1/(\w+)', 1))
            # Clean up
            .drop('json_value'))


def write_to_hdfs(df):
    """Write processed data to HDFS in Parquet format"""
    return (df.writeStream
            .format('parquet')
            .option('path', HDFS_PROCESSED_PATH)
            .option('checkpointLocation', CHECKPOINT_LOCATION)
            .partitionBy('year', 'month', 'day', 'hour')
            .trigger(processingTime='60 seconds')
            .start())


def create_aggregated_metrics(df):
    """Create aggregated metrics for monitoring"""
    return (df
            .withWatermark('timestamp', '1 minute')
            .groupBy(
                window(col('timestamp'), '1 minute'),
                col('server_host'),
                col('endpoint_category')
            )
            .agg(
                count('*').alias('total_requests'),
                sum(when(col('is_error'), 1).otherwise(0)).alias('error_count'),
                sum(when(col('is_5xx_error'), 1).otherwise(0)).alias('error_5xx_count'),
                avg('response_time_ms').alias('avg_response_time'),
                max('response_time_ms').alias('max_response_time'),
                min('response_time_ms').alias('min_response_time')
            )
            .withColumn('error_rate',
                        when(col('total_requests') > 0,
                             col('error_count') / col('total_requests'))
                        .otherwise(0))
            .withColumn('error_5xx_rate',
                        when(col('total_requests') > 0,
                             col('error_5xx_count') / col('total_requests'))
                        .otherwise(0)))


def write_metrics_to_hdfs(df):
    """Write aggregated metrics to HDFS"""
    return (df.writeStream
            .format('parquet')
            .option('path', f'{HDFS_PROCESSED_PATH}/metrics')
            .option('checkpointLocation', f'{CHECKPOINT_LOCATION}/metrics')
            .partitionBy('server_host')
            .trigger(processingTime='60 seconds')
            .start())


def main():
    print('=' * 60)
    print('HTTP Log Streaming Processor')
    print('=' * 60)
    print(f'Kafka: {KAFKA_BOOTSTRAP_SERVERS}')
    print(f'Topic: {KAFKA_TOPIC}')
    print(f'HDFS Raw: {HDFS_RAW_PATH}')
    print(f'HDFS Processed: {HDFS_PROCESSED_PATH}')
    print('=' * 60)

    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('WARN')

    print('Spark session created')

    # Read from Kafka
    kafka_df = read_from_kafka(spark)
    print('Kafka stream initialized')

    # Parse logs
    parsed_df = parse_logs(kafka_df)
    print('Log parser initialized')

    # Enrich logs
    enriched_df = enrich_logs(parsed_df)
    print('Log enrichment initialized')

    # Write to HDFS
    query = write_to_hdfs(enriched_df)
    print('HDFS writer started')

    # Wait for termination
    query.awaitTermination()


if __name__ == '__main__':
    main()
