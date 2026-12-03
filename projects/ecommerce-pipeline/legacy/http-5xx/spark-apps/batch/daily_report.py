#!/usr/bin/env python3
"""
Spark Batch Job: Daily HTTP Log Analytics
Reads processed logs from HDFS, generates reports
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
import os
import argparse
from datetime import datetime, timedelta

# Configuration
HDFS_PROCESSED_PATH = os.getenv('HDFS_PROCESSED_PATH', 'hdfs://namenode:9000/data/processed/http_logs')
HDFS_REPORTS_PATH = os.getenv('HDFS_REPORTS_PATH', 'hdfs://namenode:9000/data/curated/reports')


def create_spark_session():
    """Create Spark session for batch processing"""
    return (SparkSession.builder
            .appName('DailyHTTPLogAnalytics')
            .master('spark://spark-master:7077')
            .config('spark.hadoop.fs.defaultFS', 'hdfs://namenode:9000')
            .config('spark.hadoop.dfs.client.use.datanode.hostname', 'true')
            .config('spark.executor.memory', '1g')
            .config('spark.executor.cores', '1')
            .config('spark.sql.adaptive.enabled', 'true')
            .getOrCreate())


def read_processed_logs(spark, date):
    """Read processed logs from HDFS for a specific date"""
    year, month, day = date.split('-')

    path = f'{HDFS_PROCESSED_PATH}/year={year}/month={month}/day={day}'

    print(f'Reading from: {path}')

    return spark.read.parquet(path)


def generate_request_summary(df):
    """Generate request summary by endpoint"""
    return (df
            .groupBy('endpoint', 'method')
            .agg(
                count('*').alias('total_requests'),
                sum(when(col('is_error'), 1).otherwise(0)).alias('error_count'),
                sum(when(col('is_5xx_error'), 1).otherwise(0)).alias('error_5xx_count'),
                avg('response_time_ms').alias('avg_response_time_ms'),
                expr('percentile_approx(response_time_ms, 0.95)').alias('p95_response_time_ms'),
                sum('request_size_bytes').alias('total_request_bytes'),
                sum('response_size_bytes').alias('total_response_bytes')
            )
            .withColumn('error_rate', col('error_count') / col('total_requests'))
            .withColumn('error_5xx_rate', col('error_5xx_count') / col('total_requests'))
            .orderBy(desc('total_requests')))


def generate_server_health(df):
    """Generate server health metrics"""
    window_spec = Window.partitionBy('server_host')

    return (df
            .withColumn('total_server_requests', count('*').over(window_spec))
            .groupBy('server_host')
            .agg(
                count('*').alias('total_requests'),
                sum(when(col('is_error'), 1).otherwise(0)).alias('error_count'),
                sum(when(col('is_5xx_error'), 1).otherwise(0)).alias('error_5xx_count'),
                avg('response_time_ms').alias('avg_response_time_ms'),
                max('response_time_ms').alias('max_response_time_ms'),
                countDistinct('user_id').alias('unique_users'),
                countDistinct('session_id').alias('unique_sessions')
            )
            .withColumn('error_rate', col('error_count') / col('total_requests'))
            .withColumn('error_5xx_rate', col('error_5xx_count') / col('total_requests'))
            .withColumn('requests_per_user', col('total_requests') / col('unique_users'))
            .orderBy('server_host'))


def generate_hourly_traffic(df):
    """Generate hourly traffic distribution"""
    return (df
            .groupBy('hour')
            .agg(
                count('*').alias('total_requests'),
                sum(when(col('is_error'), 1).otherwise(0)).alias('error_count'),
                avg('response_time_ms').alias('avg_response_time_ms')
            )
            .withColumn('error_rate', col('error_count') / col('total_requests'))
            .orderBy('hour'))


def generate_user_agents(df):
    """Generate user agent distribution"""
    return (df
            .groupBy('user_agent')
            .agg(count('*').alias('request_count'))
            .orderBy(desc('request_count'))
            .limit(10))


def generate_error_analysis(df):
    """Generate detailed error analysis"""
    return (df
            .filter(col('is_error'))
            .groupBy('status_code', 'endpoint', 'method')
            .agg(
                count('*').alias('error_count'),
                collect_set('server_host').alias('affected_servers'),
                avg('response_time_ms').alias('avg_response_time_ms')
            )
            .orderBy(desc('error_count')))


def generate_latency_analysis(df):
    """Generate latency distribution analysis"""
    return (df
            .groupBy('latency_category')
            .agg(
                count('*').alias('request_count'),
                avg('response_time_ms').alias('avg_response_time_ms'),
                min('response_time_ms').alias('min_response_time_ms'),
                max('response_time_ms').alias('max_response_time_ms'),
                collect_set('endpoint').alias('sample_endpoints')
            )
            .orderBy('avg_response_time_ms'))


def save_report(df, report_name, date, format='parquet'):
    """Save report to HDFS"""
    output_path = f'{HDFS_REPORTS_PATH}/{report_name}/date={date}'

    if format == 'parquet':
        df.write.mode('overwrite').parquet(output_path)
    elif format == 'csv':
        df.write.mode('overwrite').option('header', 'true').csv(f'{output_path}.csv')

    print(f'Saved {report_name} to {output_path}')

    # Also print sample to console
    print(f'\n{report_name.upper()} SAMPLE:')
    df.show(10, truncate=False)


def main():
    parser = argparse.ArgumentParser(description='Daily HTTP Log Analytics')
    parser.add_argument('--date', type=str, required=False,
                        default=(datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d'),
                        help='Date to process (YYYY-MM-DD)')
    args = parser.parse_args()

    print('=' * 60)
    print('Daily HTTP Log Analytics')
    print('=' * 60)
    print(f'Processing date: {args.date}')
    print(f'HDFS Processed Path: {HDFS_PROCESSED_PATH}')
    print(f'HDFS Reports Path: {HDFS_REPORTS_PATH}')
    print('=' * 60)

    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('WARN')

    print('Spark session created')

    # Read processed logs
    try:
        logs_df = read_processed_logs(spark, args.date)
        print(f'Loaded {logs_df.count()} log records')
    except Exception as e:
        print(f'Error reading logs: {e}')
        return

    # Generate reports
    print('\nGenerating reports...')

    # 1. Request Summary
    request_summary = generate_request_summary(logs_df)
    save_report(request_summary, 'request_summary', args.date)

    # 2. Server Health
    server_health = generate_server_health(logs_df)
    save_report(server_health, 'server_health', args.date)

    # 3. Hourly Traffic
    hourly_traffic = generate_hourly_traffic(logs_df)
    save_report(hourly_traffic, 'hourly_traffic', args.date)

    # 4. User Agents
    user_agents = generate_user_agents(logs_df)
    save_report(user_agents, 'user_agents', args.date)

    # 5. Error Analysis
    error_analysis = generate_error_analysis(logs_df)
    save_report(error_analysis, 'error_analysis', args.date)

    # 6. Latency Analysis
    latency_analysis = generate_latency_analysis(logs_df)
    save_report(latency_analysis, 'latency_analysis', args.date)

    print('\n' + '=' * 60)
    print('Daily analytics completed!')
    print('=' * 60)

    spark.stop()


if __name__ == '__main__':
    main()
