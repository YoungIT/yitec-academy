#!/usr/bin/env python3
"""
HTTP Access Log Generator for Data Pipeline Demo
Generates mock HTTP access logs and sends to Kafka
"""

import json
import random
import time
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer
import os

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'http-logs')
LOG_FILE = os.getenv('LOG_FILE', '/logs/http_access.log')
MESSAGES_PER_SECOND = float(os.getenv('MESSAGES_PER_SECOND', '5'))
ERROR_SPIKE_PROBABILITY = float(os.getenv('ERROR_SPIKE_PROBABILITY', '0.05'))

fake = Faker()

# HTTP Methods
HTTP_METHODS = ['GET', 'POST', 'PUT', 'DELETE', 'PATCH']
METHOD_WEIGHTS = [70, 20, 5, 3, 2]

# HTTP Status Codes
HTTP_STATUS_CODES = {
    'success': [200, 201, 204, 301, 302],
    'client_error': [400, 401, 403, 404, 422, 429],
    'server_error': [500, 502, 503, 504]
}

# Endpoints
ENDPOINTS = [
    '/api/v1/users',
    '/api/v1/products',
    '/api/v1/orders',
    '/api/v1/auth/login',
    '/api/v1/auth/logout',
    '/api/v1/payments',
    '/api/v1/search',
    '/api/v1/reports',
    '/health',
    '/metrics'
]

# User Agents
USER_AGENTS = [
    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36',
    'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36',
    'PostmanRuntime/7.32.3',
    'python-requests/2.31.0',
    'curl/7.88.1'
]


def generate_log_entry(induce_error_spike=False):
    """Generate a single HTTP access log entry"""
    
    # Determine status code
    if induce_error_spike:
        # During error spike, 40% chance of 5xx error
        status_category = random.choices(
            ['success', 'client_error', 'server_error'],
            weights=[30, 30, 40]
        )[0]
    else:
        # Normal distribution
        status_category = random.choices(
            ['success', 'client_error', 'server_error'],
            weights=[85, 12, 3]
        )[0]
    
    status_code = random.choice(HTTP_STATUS_CODES[status_category])
    
    # Generate log entry
    entry = {
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'method': random.choices(HTTP_METHODS, weights=METHOD_WEIGHTS)[0],
        'endpoint': random.choice(ENDPOINTS),
        'status_code': status_code,
        'response_time_ms': random.randint(10, 2000) if status_code >= 400 else random.randint(5, 500),
        'user_ip': fake.ipv4(),
        'user_agent': random.choice(USER_AGENTS),
        'user_id': f'user_{random.randint(1000, 9999)}' if random.random() > 0.3 else None,
        'session_id': fake.uuid4(),
        'request_size_bytes': random.randint(100, 10000),
        'response_size_bytes': random.randint(200, 50000),
        'server_host': f'server-{random.randint(1, 5)}.example.com',
        'is_error_spike': induce_error_spike
    }
    
    return entry


def wait_for_kafka(bootstrap_servers, max_retries=30, retry_interval=5):
    """Wait for Kafka to be available"""
    print(f'Waiting for Kafka at {bootstrap_servers}...')
    
    for i in range(max_retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8')
            )
            producer.close()
            print(f'Kafka is available after {i+1} attempts')
            return True
        except Exception as e:
            print(f'Attempt {i+1}/{max_retries}: Kafka not ready - {e}')
            time.sleep(retry_interval)
    
    raise Exception('Kafka not available after maximum retries')


def create_kafka_producer(bootstrap_servers):
    """Create Kafka producer"""
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=3
    )


def main():
    print('Starting HTTP Access Log Generator...')
    print(f'Kafka: {KAFKA_BOOTSTRAP_SERVERS}')
    print(f'Topic: {KAFKA_TOPIC}')
    print(f'Rate: {MESSAGES_PER_SECOND} messages/second')
    
    # Wait for Kafka
    wait_for_kafka(KAFKA_BOOTSTRAP_SERVERS)
    
    # Create producer
    producer = create_kafka_producer(KAFKA_BOOTSTRAP_SERVERS)
    
    # Ensure log directory exists
    os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
    
    interval = 1.0 / MESSAGES_PER_SECOND
    message_count = 0
    error_spike_active = False
    error_spike_counter = 0
    
    print('Generating logs...')
    
    try:
        while True:
            # Simulate occasional error spikes
            if not error_spike_active and random.random() < ERROR_SPIKE_PROBABILITY:
                error_spike_active = True
                error_spike_counter = random.randint(20, 50)
                print(f'\n!!! ERROR SPIKE STARTED - {error_spike_counter} messages !!!')
            
            if error_spike_active:
                error_spike_counter -= 1
                if error_spike_counter <= 0:
                    error_spike_active = False
                    print('\n!!! ERROR SPIKE ENDED !!!')
            
            # Generate log entry
            log_entry = generate_log_entry(induce_error_spike=error_spike_active)
            
            # Send to Kafka
            try:
                future = producer.send(KAFKA_TOPIC, value=log_entry)
                future.get(timeout=10)
            except Exception as e:
                print(f'Error sending to Kafka: {e}')
            
            # Also write to file for Fluent Bit
            with open(LOG_FILE, 'a') as f:
                f.write(json.dumps(log_entry) + '\n')
            
            message_count += 1
            
            if message_count % 100 == 0:
                print(f'Generated {message_count} logs')
            
            time.sleep(interval)
            
    except KeyboardInterrupt:
        print(f'\nStopping generator. Total messages: {message_count}')
        producer.flush()
        producer.close()


if __name__ == '__main__':
    main()
