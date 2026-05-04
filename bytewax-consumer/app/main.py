from bytewax.connectors.kafka import operators as kop, KafkaSinkMessage, KafkaSourceMessage
from bytewax import operators as op
from bytewax.dataflow import Dataflow
import json
import logging
import os
from datetime import datetime

from app.pyspark_ocr import tesseract_with_spark

# Configure logging for bytewax
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Get Kafka bootstrap servers from environment variable
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
brokers = [server.strip() for server in KAFKA_BOOTSTRAP_SERVERS.split(",")]
logger.info(f"Connecting to Kafka brokers: {brokers}")

flow = Dataflow("pdf-processor")

# Input from Kafka topic
kinp = kop.input("kafka-in", flow, brokers=brokers, topics=["in-topic"])

# Handle errors
errs = op.inspect("errors", kinp.errs).then(op.raises, "crash-on-err")

# Step 1: Print and parse Kafka messages
def parse_kafka_message(kafka_msg: KafkaSourceMessage):
    """Parse Kafka message and extract JSON content with error handling"""
    try:
        logger.info(f"Received Kafka message: topic={kafka_msg.topic}, partition={kafka_msg.partition}, offset={kafka_msg.offset}")
        
        # Parse JSON from message value
        message_data = json.loads(kafka_msg.value)
        
        # Add Kafka timestamp as 'date' field
        message_data['date'] = str(datetime.now().timestamp())
        message_data['kafka_timestamp'] = kafka_msg.timestamp

        # Normalize known input field variants from upstream services.
        message_data['pdf_file'] = (
            message_data.get('pdf_file')
            or message_data.get('filename')
            or message_data.get('file_name')
        )
        message_data['image_data'] = (
            message_data.get('image_data')
            or message_data.get('image_base64')
        )

        if not message_data.get('pdf_file'):
            logger.warning(f"Message {message_data.get('id')} has no pdf_file/filename field")

        if not message_data.get('image_data'):
            logger.warning(f"Message {message_data.get('id')} has no image_data/image_base64 field")
        
        logger.info(f"Parsed message: pdf_file={message_data.get('pdf_file')}, id={message_data.get('id')}")
        return message_data
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse JSON from message: {e}")
        return None
    except Exception as e:
        logger.error(f"Error processing message: {e}")
        return None

parsed = op.map("parse_message", kinp.oks, parse_kafka_message)

# Step 2: Filter out None values (failed parses)
def is_valid_message(msg):
    return msg is not None

valid_msgs = op.filter("filter_valid", parsed, is_valid_message)

# Step 3: Filter by processing_deadline
def check_deadline(msg):
    """Filter messages that have not exceeded their processing deadline"""
    try:
        deadline_timestamp = float(msg.get('processing_deadline', float('inf')))
        current_timestamp = datetime.now().timestamp()
        
        if current_timestamp > deadline_timestamp:
            logger.warning(f"Message {msg.get('id')} has exceeded deadline. Current: {current_timestamp}, Deadline: {deadline_timestamp}")
            return False
        
        return True
    except Exception as e:
        logger.error(f"Error checking deadline: {e}")
        return False

valid_deadline = op.filter("filter_deadline", valid_msgs, check_deadline)

# Step 4: Format output message
def extract_ocr_text(image_data: str) -> str:
    """Run PySpark OCR on a single base64 image and return extracted text."""
    if not image_data:
        return ""

    try:
        result_df = tesseract_with_spark([image_data])
        rows = result_df.select("ocr_text").collect()
        if not rows:
            return ""
        ocr_text = rows[0]["ocr_text"] or ""
        if not ocr_text:
            logger.warning("OCR returned empty text. Verify Tesseract installation and Spark connectivity.")
        return ocr_text
    except Exception as e:
        logger.error(f"OCR processing failed: {e}")
        return ""


def format_output(msg):
    """Format processed message for output"""
    ocr_text = extract_ocr_text(msg.get('image_data'))

    output_msg = {
        'pdf_file': msg.get('pdf_file'),
        'id': msg.get('id'),
        'image_data': ocr_text,
        'ocr_text': ocr_text,
        'processing_deadline': msg.get('processing_deadline'),
        'date': msg.get('date'),
        'status': 'processed'
    }
    
    logger.info(f"Processing: {msg.get('pdf_file')} (id: {msg.get('id')})")
    
    return KafkaSinkMessage(
        key=msg.get('pdf_file', 'unknown').encode('utf-8'),
        value=json.dumps(output_msg).encode('utf-8')
    )

formatted = op.map("format_output", valid_deadline, format_output)

# Output to Kafka
kop.output("kafka-out", formatted, brokers=brokers, topic="out-topic")