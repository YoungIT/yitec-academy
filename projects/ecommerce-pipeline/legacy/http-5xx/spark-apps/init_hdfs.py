#!/usr/bin/env python3
"""
HDFS Directory Structure Initializer
Creates the required HDFS directories for the pipeline
"""

from pyspark.sql import SparkSession
import os

# HDFS paths to create
HDFS_PATHS = [
    '/data',
    '/data/raw',
    '/data/raw/http_logs',
    '/data/raw/events',
    '/data/raw/database',
    '/data/processed',
    '/data/processed/http_logs',
    '/data/processed/http_logs/metrics',
    '/data/curated',
    '/data/curated/reports',
    '/data/curated/alerts',
    '/data/staging',
    '/checkpoints',
    '/checkpoints/http_logs',
    '/checkpoints/http_logs/metrics'
]


def create_spark_session():
    """Create Spark session"""
    return (SparkSession.builder
            .appName('HDFSInitializer')
            .master('spark://spark-master:7077')
            .config('spark.hadoop.fs.defaultFS', 'hdfs://namenode:9000')
            .config('spark.hadoop.dfs.client.use.datanode.hostname', 'true')
            .getOrCreate())


def create_hdfs_dirs(spark):
    """Create HDFS directories"""
    fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
        spark._jsc.hadoopConfiguration()
    )

    for path in HDFS_PATHS:
        hdfs_path = spark._jvm.org.apache.hadoop.fs.Path(path)
        try:
            if not fs.exists(hdfs_path):
                fs.mkdirs(hdfs_path)
                print(f'Created: {path}')
            else:
                print(f'Exists: {path}')
        except Exception as e:
            print(f'Error creating {path}: {e}')

    fs.close()


def main():
    print('=' * 60)
    print('HDFS Directory Initializer')
    print('=' * 60)

    spark = create_spark_session()
    spark.sparkContext.setLogLevel('WARN')

    print('\nCreating HDFS directories...')
    create_hdfs_dirs(spark)

    print('\n' + '=' * 60)
    print('HDFS initialization completed!')
    print('=' * 60)

    spark.stop()


if __name__ == '__main__':
    main()
