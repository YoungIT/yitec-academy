#!/usr/bin/env python3
"""
Spark Streaming Job: Real-time Error Detection & Alerting
Monitors HTTP logs and detects 5xx error spikes
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os
import json
import requests

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'http-logs')
ALERT_WEBHOOK_URL = os.getenv('ALERT_WEBHOOK_URL', '')  # Slack webhook
ERROR_THRESHOLD = float(os.getenv('ERROR_THRESHOLD', '0.15'))  # 15% error rate
MIN_REQUESTS_THRESHOLD = int(os.getenv('MIN_REQUESTS_THRESHOLD', '10'))
WINDOW_DURATION = os.getenv('WINDOW_DURATION', '1 minute')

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
            .appName('ErrorDetectionStreaming')
            .master('spark://spark-master:7077')
            .config('spark.executor.memory', '512m')
            .config('spark.executor.cores', '1')
            .getOrCreate())


def send_alert(alert_data):
    """Send alert to webhook (Slack, etc.)"""
    if not ALERT_WEBHOOK_URL:
        print(f'[ALERT] {json.dumps(alert_data, indent=2)}')
        return

    payload = {
        'text': f":rotating_light: *HTTP Error Spike Detected*\n"
                f"> *Server:* {alert_data.get('server_host', 'N/A')}\n"
                f"> *Time Window:* {alert_data.get('window', 'N/A')}\n"
                f"> *5xx Error Rate:* {alert_data.get('error_5xx_rate', 0):.2%}\n"
                f"> *Total Requests:* {alert_data.get('total_requests', 0)}\n"
                f"> *5xx Errors:* {alert_data.get('error_5xx_count', 0)}"
    }

    try:
        requests.post(ALERT_WEBHOOK_URL, json=payload, timeout=5)
    except Exception as e:
        print(f'Failed to send alert: {e}')


def detect_error_spikes(spark):
    """Detect 5xx error spikes in real-time"""
    # Read from Kafka
    kafka_df = (spark.readStream
                .format('kafka')
                .option('kafka.bootstrap.servers', KAFKA_BOOTSTRAP_SERVERS)
                .option('subscribe', KAFKA_TOPIC)
                .option('startingOffsets', 'latest')
                .load())

    # Parse JSON
    parsed_df = (kafka_df
                 .selectExpr('CAST(value AS STRING) as json_value')
                 .withColumn('data', from_json(col('json_value'), LOG_SCHEMA))
                 .select('data.*'))

    # Calculate metrics with windowing
    metrics_df = (parsed_df
                  .withWatermark('timestamp', '1 minute')
                  .groupBy(
                      window(col('timestamp'), WINDOW_DURATION),
                      col('server_host')
                  )
                  .agg(
                      count('*').alias('total_requests'),
                      sum(when(col('status_code') >= 500, 1).otherwise(0)).alias('error_5xx_count'),
                      sum(when(col('status_code') >= 400, 1).otherwise(0)).alias('error_count'),
                      collect_list('endpoint').alias('affected_endpoints')
                  )
                  .withColumn('error_5xx_rate',
                              when(col('total_requests') > 0,
                                   col('error_5xx_count') / col('total_requests'))
                              .otherwise(0))
                  .withColumn('error_rate',
                              when(col('total_requests') > 0,
                                   col('error_count') / col('total_requests'))
                              .otherwise(0)))

    # Filter for alerts
    alert_df = (metrics_df
                .filter(
                    (col('error_5xx_rate') > ERROR_THRESHOLD) &
                    (col('total_requests') >= MIN_REQUESTS_THRESHOLD)
                )
                .select(
                    col('window'),
                    col('server_host'),
                    col('total_requests'),
                    col('error_5xx_count'),
                    col('error_5xx_rate'),
                    col('error_count'),
                    col('error_rate')
                ))

    return alert_df


def foreach_batch_alert(df, epoch_id):
    """Process each batch and send alerts"""
    alerts = df.collect()

    for alert in alerts:
        alert_dict = {
            'window': str(alert['window']),
            'server_host': alert['server_host'],
            'total_requests': alert['total_requests'],
            'error_5xx_count': alert['error_5xx_count'],
            'error_5xx_rate': alert['error_5xx_rate'],
            'error_count': alert['error_count'],
            'error_rate': alert['error_rate'],
            'epoch_id': epoch_id
        }

        print(f'\n{"="*60}')
        print(f'ERROR SPIKE DETECTED!')
        print(f'{"="*60}')
        print(f'Server: {alert_dict["server_host"]}')
        print(f'Window: {alert_dict["window"]}')
        print(f'5xx Error Rate: {alert_dict["error_5xx_rate"]:.2%}')
        print(f'Total Requests: {alert_dict["total_requests"]}')
        print(f'5xx Errors: {alert_dict["error_5xx_count"]}')
        print(f'{"="*60}\n')

        send_alert(alert_dict)


def main():
    print('=' * 60)
    print('HTTP Error Detection Streaming')
    print('=' * 60)
    print(f'Kafka: {KAFKA_BOOTSTRAP_SERVERS}')
    print(f'Topic: {KAFKA_TOPIC}')
    print(f'Error Threshold: {ERROR_THRESHOLD:.0%}')
    print(f'Min Requests: {MIN_REQUESTS_THRESHOLD}')
    print(f'Window: {WINDOW_DURATION}')
    print('=' * 60)

    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('WARN')

    # Detect error spikes
    alert_df = detect_error_spikes(spark)

    # Write alerts
    query = (alert_df.writeStream
             .outputMode('update')
             .foreachBatch(foreach_batch_alert)
             .trigger(processingTime='30 seconds')
             .start())

    print('Error detection started. Monitoring...')

    query.awaitTermination()


if __name__ == '__main__':
    main()
