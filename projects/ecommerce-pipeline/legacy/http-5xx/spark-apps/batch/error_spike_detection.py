#!/usr/bin/env python3
"""
Spark Batch Job: Error Spike Detection (Historical)
Analyzes historical data to detect past error spikes
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
import os
import argparse
from datetime import datetime, timedelta

# Configuration
HDFS_PROCESSED_PATH = os.getenv('HDFS_PROCESSED_PATH', 'hdfs://namenode:9000/data/processed/http_logs')
HDFS_ALERTS_PATH = os.getenv('HDFS_ALERTS_PATH', 'hdfs://namenode:9000/data/curated/alerts')
ERROR_THRESHOLD = float(os.getenv('ERROR_THRESHOLD', '0.15'))
MIN_REQUESTS = int(os.getenv('MIN_REQUESTS', '10'))


def create_spark_session():
    """Create Spark session"""
    return (SparkSession.builder
            .appName('ErrorSpikeDetectionBatch')
            .master('spark://spark-master:7077')
            .config('spark.hadoop.fs.defaultFS', 'hdfs://namenode:9000')
            .config('spark.hadoop.dfs.client.use.datanode.hostname', 'true')
            .config('spark.executor.memory', '1g')
            .getOrCreate())


def read_logs(spark, date):
    """Read logs for specific date"""
    year, month, day = date.split('-')
    path = f'{HDFS_PROCESSED_PATH}/year={year}/month={month}/day={day}'
    
    print(f'Reading from: {path}')
    return spark.read.parquet(path)


def detect_error_spikes(df, window_minutes=5):
    """Detect error spikes using sliding windows"""
    
    # Create time window
    df_with_window = df.withColumn(
        'time_window',
        window(col('timestamp'), f'{window_minutes} minutes')
    )
    
    # Aggregate by window and server
    windowed_stats = (df_with_window
                      .groupBy('time_window', 'server_host')
                      .agg(
                          count('*').alias('total_requests'),
                          sum(when(col('is_5xx_error'), 1).otherwise(0)).alias('error_5xx_count'),
                          sum(when(col('is_error'), 1).otherwise(0)).alias('error_count'),
                          collect_set('endpoint').alias('affected_endpoints')
                      )
                      .withColumn('error_5xx_rate',
                                  when(col('total_requests') > 0,
                                       col('error_5xx_count') / col('total_requests'))
                                  .otherwise(0))
                      .withColumn('error_rate',
                                  when(col('total_requests') > 0,
                                       col('error_count') / col('total_requests'))
                                  .otherwise(0)))
    
    # Filter for spikes
    spikes = (windowed_stats
              .filter(
                  (col('error_5xx_rate') > ERROR_THRESHOLD) &
                  (col('total_requests') >= MIN_REQUESTS)
              )
              .withColumn('spike_severity',
                          when(col('error_5xx_rate') > 0.5, 'critical')
                          .when(col('error_5xx_rate') > 0.3, 'high')
                          .when(col('error_5xx_rate') > 0.15, 'medium')
                          .otherwise('low'))
              .withColumn('detected_at', current_timestamp())
              .orderBy(desc('error_5xx_rate')))
    
    return spikes


def analyze_spike_patterns(spikes_df):
    """Analyze patterns in detected spikes"""
    
    # Spikes by server
    by_server = (spikes_df
                 .groupBy('server_host')
                 .agg(
                     count('*').alias('spike_count'),
                     avg('error_5xx_rate').alias('avg_error_rate'),
                     max('error_5xx_rate').alias('max_error_rate'),
                     sum('error_5xx_count').alias('total_5xx_errors')
                 )
                 .orderBy(desc('spike_count')))
    
    # Spikes by severity
    by_severity = (spikes_df
                   .groupBy('spike_severity')
                   .agg(count('*').alias('count'))
                   .orderBy(desc('count')))
    
    # Spikes by hour of day
    by_hour = (spikes_df
               .withColumn('hour', hour(col('time_window.start')))
               .groupBy('hour')
               .agg(count('*').alias('spike_count'))
               .orderBy('hour'))
    
    return by_server, by_severity, by_hour


def generate_spike_report(spikes_df, date):
    """Generate detailed spike report"""
    
    print('\n' + '=' * 60)
    print('ERROR SPIKE DETECTION REPORT')
    print('=' * 60)
    print(f'Date: {date}')
    print(f'Threshold: {ERROR_THRESHOLD:.0%} 5xx error rate')
    print(f'Minimum requests: {MIN_REQUESTS}')
    print('=' * 60)
    
    total_spikes = spikes_df.count()
    print(f'\nTotal spikes detected: {total_spikes}')
    
    if total_spikes > 0:
        print('\nTOP SPIKES:')
        spikes_df.select(
            'time_window',
            'server_host',
            'total_requests',
            'error_5xx_count',
            'error_5xx_rate',
            'spike_severity'
        ).show(10, truncate=False)
        
        # Analyze patterns
        by_server, by_severity, by_hour = analyze_spike_patterns(spikes_df)
        
        print('\nSPIKES BY SERVER:')
        by_server.show(truncate=False)
        
        print('\nSPIKES BY SEVERITY:')
        by_severity.show(truncate=False)
        
        print('\nSPIKES BY HOUR:')
        by_hour.show(truncate=False)
    
    print('=' * 60)


def save_spikes(spikes_df, date):
    """Save detected spikes to HDFS"""
    output_path = f'{HDFS_ALERTS_PATH}/error_spikes/date={date}'
    
    (spikes_df.write
     .mode('overwrite')
     .parquet(output_path))
    
    print(f'Saved spikes to {output_path}')


def main():
    parser = argparse.ArgumentParser(description='Error Spike Detection (Batch)')
    parser.add_argument('--date', type=str, required=False,
                        default=(datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d'),
                        help='Date to analyze (YYYY-MM-DD)')
    parser.add_argument('--window-minutes', type=int, default=5,
                        help='Window size in minutes')
    args = parser.parse_args()
    
    print('=' * 60)
    print('Error Spike Detection (Batch Processing)')
    print('=' * 60)
    print(f'Date: {args.date}')
    print(f'Window: {args.window_minutes} minutes')
    print('=' * 60)
    
    # Create Spark session
    spark = create_spark_session()
    spark.sparkContext.setLogLevel('WARN')
    
    # Read logs
    try:
        logs_df = read_logs(spark, args.date)
        print(f'Loaded logs for {args.date}')
    except Exception as e:
        print(f'Error reading logs: {e}')
        spark.stop()
        return
    
    # Detect spikes
    spikes_df = detect_error_spikes(logs_df, args.window_minutes)
    
    # Generate report
    generate_spike_report(spikes_df, args.date)
    
    # Save results
    save_spikes(spikes_df, args.date)
    
    spark.stop()


if __name__ == '__main__':
    main()
