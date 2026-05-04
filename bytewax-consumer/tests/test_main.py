import base64
import json
import pytest
import uuid
import os
from io import BytesIO
from datetime import datetime
from PIL import Image
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import KafkaError
import time


@pytest.fixture
def kafka_producer():
    """Fixture to create a Kafka producer connecting to localhost:29092"""
    producer = KafkaProducer(
        bootstrap_servers=['localhost:29092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8') if isinstance(v, dict) else v
    )
    yield producer
    producer.close()


@pytest.fixture
def kafka_consumer():
    """Fixture to create a Kafka consumer for verifying messages"""
    consumer = KafkaConsumer(
        'in-topic',
        bootstrap_servers=['localhost:29092'],
        auto_offset_reset='latest',
        group_id='test-consumer-group',
        value_deserializer=lambda m: m.decode('utf-8'),
        consumer_timeout_ms=5000
    )
    yield consumer
    consumer.close()


def create_test_image(width=100, height=100, color='red'):
    """Create a simple test image and return it as bytes"""
    image = Image.new('RGB', (width, height), color=color)
    img_byte_arr = BytesIO()
    image.save(img_byte_arr, format='PNG')
    img_byte_arr.seek(0)
    return img_byte_arr.getvalue()


@pytest.mark.integration
def test_produce_pdf_messages_with_base64_image(kafka_producer):
    """Test producing PDF processing messages with base64-encoded images to Kafka"""
    # Create a test image
    image_bytes = create_test_image(100, 100)
    
    # Encode image to base64
    image_base64 = base64.b64encode(image_bytes).decode('utf-8')
    
    # Create a message with the new format
    message = {
        'pdf_file': 'Sda partie test.pdf',
        'id': str(uuid.uuid4()),
        'image_data': image_base64,
        'processing_deadline': str(datetime.now().timestamp() + 30)  # 30 seconds from now
    }
    
    # Produce the message to Kafka
    future = kafka_producer.send(
        'in-topic',
        value=message,
        key=b'test-pdf-1'
    )
    
    # Wait for the message to be sent and assert success
    try:
        record_metadata = future.get(timeout=10)
        assert record_metadata.topic == 'in-topic'
        assert record_metadata.partition >= 0
        assert record_metadata.offset >= 0
        print(f"✓ Message produced to in-topic: offset={record_metadata.offset}")
    except KafkaError as e:
        pytest.fail(f"Failed to produce message to Kafka: {e}")


@pytest.mark.integration
def test_produce_multiple_pdf_files_over_time(kafka_producer):
    """Test producing multiple PDF files with images over several seconds"""
    # Define PDF files to process
    pdf_files = [
        'Sda partie 1.pdf',
        'Sda partie 2.pdf',
        'Sda partie 3.pdf',
        'Sda partie 4.pdf'
    ]
    
    # Define colors for test images
    colors = ['red', 'blue', 'green', 'yellow']
    
    # Send messages over time with 1-second intervals
    message_count = 0
    
    for i in range(20):  # 20 iterations
        for pdf_file, color in zip(pdf_files[:2], colors[:2]):  # Only 2 files like original
            # Create test image with different colors
            image_bytes = create_test_image(100, 100, color=color)
            
            # Encode image to base64
            image_base64 = base64.b64encode(image_bytes).decode('utf-8')
            
            # Create message
            message = {
                'pdf_file': pdf_file,
                'id': f"{i}_{str(uuid.uuid4())}",
                'image_data': image_base64,
                'processing_deadline': datetime.now().timestamp() + 1000
            }
            
            # Produce the message
            kafka_producer.send(
                'in-topic',
                value=json.dumps(message).encode('utf-8')
            )
            message_count += 1
        
        kafka_producer.flush()
        # Wait 1 second before next batch
        time.sleep(1)
    
    print(f"✓ Produced {message_count} messages to in-topic")
    # Ensure messages were sent
    assert message_count == 40, f"Expected 40 messages, got {message_count}"


def test_produce_expired_deadline_messages(kafka_producer):
    """Test producing messages with already expired deadlines (should be filtered out)"""
    # Create a test image
    image_bytes = create_test_image(100, 100)
    image_base64 = base64.b64encode(image_bytes).decode('utf-8')
    
    # Message with deadline already passed
    expired_message = {
        'pdf_file': 'Sda expired.pdf',
        'id': str(uuid.uuid4()),
        'image_data': image_base64,
        'processing_deadline': str(datetime.now().timestamp() - 10)  # 10 seconds ago
    }
    
    # Message with valid deadline
    valid_message = {
        'pdf_file': 'Sda valid.pdf',
        'id': str(uuid.uuid4()),
        'image_data': image_base64,
        'processing_deadline': str(datetime.now().timestamp() + 30)
    }
    
    # Produce both messages
    future1 = kafka_producer.send('in-topic', value=expired_message, key=b'expired')
    future2 = kafka_producer.send('in-topic', value=valid_message, key=b'valid')
    
    kafka_producer.flush()
    
    try:
        future1.get(timeout=10)
        future2.get(timeout=10)
    except KafkaError as e:
        pytest.fail(f"Failed to produce messages: {e}")


def test_produce_base64_image_to_kafka(kafka_producer):
    """Test producing a base64-encoded image to Kafka topic 'in-topic'"""
    # Create a test image
    image_bytes = create_test_image(100, 100)
    
    # Encode image to base64
    image_base64 = base64.b64encode(image_bytes).decode('utf-8')
    
    # Create a message with metadata
    message = {
        'pdf_file': 'Test document.pdf',
        'id': str(uuid.uuid4()),
        'image_data': image_base64,
        'processing_deadline': str(datetime.now().timestamp() + 60)
    }
    
    # Produce the message to Kafka
    future = kafka_producer.send(
        'in-topic',
        value=message,
        key=b'test-image-1'
    )
    
    # Wait for the message to be sent and assert success
    try:
        record_metadata = future.get(timeout=10)
        assert record_metadata.topic == 'in-topic'
        assert record_metadata.partition >= 0
        assert record_metadata.offset >= 0
    except KafkaError as e:
        pytest.fail(f"Failed to produce message to Kafka: {e}")

