import pytest
import requests
import time

BASE_URL = "http://localhost:8000"


def test_produce_message():
    """Test sending a message to the /produce endpoint"""
    response = requests.post(
        f"{BASE_URL}/produce",
        params={"message": "Test message"},
        timeout=5
    )
    assert response.status_code == 200
    data = response.json()
    assert data["status"] == "sent"
    assert data["message"] == "Test message"
    assert "process_id" in data


def test_consume_messages_with_retry():
    """Test consuming messages from the /consume endpoint with retries"""
    max_retries = 20
    retry_count = 0
    
    while retry_count < max_retries:
        response = requests.get(
            f"{BASE_URL}/consume",
            params={"nb_messages": 5},
            timeout=3
        )
        
        if response.status_code == 200:
            data = response.json()
            assert "messages" in data
            if len(data["messages"]) > 0:
                break
        
        retry_count += 1
        if retry_count < max_retries:
            time.sleep(0.5)  # Wait 500ms before retrying
    
    assert response.status_code == 200, f"Failed after {max_retries} retries"


def test_produce_then_consume():
    """Test producing a message and then consuming it"""
    # Produce a message
    produce_response = requests.post(
        f"{BASE_URL}/produce",
        params={"message": "Integration test message"},
        timeout=3
    )
    assert produce_response.status_code == 200
    
    # Wait for message to be in Kafka
    time.sleep(1)
    
    # Try to consume messages up to 20 times
    max_retries = 20
    retry_count = 0
    consumed = False
    
    while retry_count < max_retries:
        consume_response = requests.get(
            f"{BASE_URL}/consume",
            params={"nb_messages": 5},
            timeout=3
        )
        
        if consume_response.status_code == 200:
            data = consume_response.json()
            if len(data["messages"]) > 0:
                consumed = True
                break
        
        retry_count += 1
        if retry_count < max_retries:
            time.sleep(0.5)
    
    assert consumed, f"Failed to consume message after {max_retries} retries"
    assert consume_response.status_code == 200
