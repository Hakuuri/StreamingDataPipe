import asyncio
from contextlib import asynccontextmanager
import contextlib
import json
import os
from typing import Annotated, AsyncIterator
import base64
import time
from uuid import uuid4

from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from fastapi import FastAPI, UploadFile, File, Form, Query
from fastapi.responses import StreamingResponse
from elasticsearch import Elasticsearch
import httpx
import pymupdf
from starlette.concurrency import run_in_threadpool

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:29092')
TOPIC = "demo-topic"
OLLAMA_BASE_URL = os.getenv('OLLAMA_BASE_URL', 'http://localhost:11434')
OLLAMA_MODEL = os.getenv('OLLAMA_MODEL', 'ministral-3:3b')
OLLAMA_URL = os.getenv('OLLAMA_URL', f"{OLLAMA_BASE_URL}/api/generate")
ELASTICSEARCH_URL = os.getenv("ELASTICSEARCH_URL", "http://localhost:9200")
ELASTICSEARCH_INDEX_PREFIX = os.getenv("ELASTICSEARCH_INDEX_PREFIX", "pdf_chunks")

producer: AIOKafkaProducer | None = None


def extract_text_from_pdf_bytes(content: bytes) -> str:
    """Extract plain text from all pages of a PDF."""
    pdf_document = pymupdf.open(stream=content, filetype="pdf")
    try:
        pages_text: list[str] = []
        for page_num in range(pdf_document.page_count):
            page_text = pdf_document[page_num].get_text().strip()
            if page_text:
                pages_text.append(f"--- Page {page_num + 1} ---\\n{page_text}")
        return "\\n\\n".join(pages_text)
    finally:
        pdf_document.close()


def chunk_text(text: str, chunk_size_words: int = 220, overlap_words: int = 40) -> list[str]:
    """Split a text into overlapping chunks that are easier to index and retrieve."""
    words = text.split()
    if not words:
        return []

    chunks: list[str] = []
    start = 0

    while start < len(words):
        end = min(len(words), start + chunk_size_words)
        chunk = " ".join(words[start:end]).strip()
        if chunk:
            chunks.append(chunk)

        if end >= len(words):
            break

        start = max(end - overlap_words, start + 1)

    return chunks


def build_pdf_chunks_context(pdf_text: str, question: str, filename: str) -> tuple[list[str], str]:
    """Index the PDF chunks in Elasticsearch and return the most relevant chunks."""
    chunks = chunk_text(pdf_text)
    if not chunks:
        return [], ""

    index_name = ELASTICSEARCH_INDEX_PREFIX
    client = Elasticsearch(ELASTICSEARCH_URL)
    relevant_chunks: list[str] = []

    try:
        client.indices.delete(index=index_name, ignore_unavailable=True)

        client.indices.create(
            index=index_name,
            settings={
                "number_of_shards": 1,
                "number_of_replicas": 0,
            },
            mappings={
                "properties": {
                    "filename": {"type": "keyword"},
                    "chunk_number": {"type": "integer"},
                    "content": {"type": "text"},
                }
            },
        )

        for chunk_number, chunk in enumerate(chunks, start=1):
            client.index(
                index=index_name,
                id=str(chunk_number),
                document={
                    "filename": filename,
                    "chunk_number": chunk_number,
                    "content": chunk,
                },
            )

        client.indices.refresh(index=index_name)

        response = client.search(
            index=index_name,
            size=5,
            query={
                "match": {
                    "content": {
                        "query": question,
                    }
                }
            },
        )

        relevant_chunks = [
            hit["_source"]["content"]
            for hit in response["hits"]["hits"]
            if hit.get("_source", {}).get("content")
        ]
    except Exception:
        relevant_chunks = []

    if relevant_chunks:
        context_chunks = relevant_chunks
    else:
        context_chunks = chunks[:5]

    context = "\\n\\n".join(
        f"Chunk {chunk_number + 1}: {chunk}"
        for chunk_number, chunk in enumerate(context_chunks)
    )
    return context_chunks, context


async def stream_ollama_generate(prompt: str) -> AsyncIterator[str]:
    """Yield SSE events from Ollama streamed generation."""
    payload = {
        "model": OLLAMA_MODEL,
        "system": "Tu es un assistant qui repond exclusivement en francais, meme si la question ou le contexte sont dans une autre langue.",
        "prompt": prompt,
        "stream": True,
    }

    try:
        async with httpx.AsyncClient(timeout=None) as client:
            async with client.stream(
                "POST",
                OLLAMA_URL,
                json=payload,
            ) as response:
                response.raise_for_status()
                async for line in response.aiter_lines():
                    if not line:
                        continue
                    try:
                        chunk = json.loads(line)
                    except json.JSONDecodeError:
                        continue

                    token = chunk.get("response", "")
                    if token:
                        # SSE requires one "data:" line per content line.
                        sse_lines = token.replace("\r\n", "\n").replace("\r", "\n").split("\n")
                        yield "".join(f"data: {line}\n" for line in sse_lines) + "\n"

                    if chunk.get("done"):
                        yield "event: done\ndata: [DONE]\n\n"
                        return
    except Exception as exc:
        yield f"event: error\ndata: Error from Ollama ({type(exc).__name__}): {exc!r}\n\n"


async def generate_ollama_text(prompt: str) -> str:
    """Return a complete non-stream answer from Ollama."""
    payload = {
        "model": OLLAMA_MODEL,
        "system": "Tu es un assistant qui repond exclusivement en francais, meme si la question ou le contexte sont dans une autre langue.",
        "prompt": prompt,
        "stream": False,
    }

    async with httpx.AsyncClient(timeout=None) as client:
        response = await client.post(OLLAMA_URL, json=payload)
        response.raise_for_status()
        body = response.json()
        return body.get("response", "")

async def create_topic_if_not_exists():
    """Create Kafka topic if it doesn't exist"""
    admin_client = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BROKER)
    await admin_client.start()
    try:
        # Get existing topics
        existing_topics = await admin_client.list_topics()
        
        if TOPIC not in existing_topics:
            try:
                print(f"Creating topic: {TOPIC}")
                new_topic = NewTopic(
                    name=TOPIC,
                    num_partitions=3,
                    replication_factor=3,
                    topic_configs={
                        'retention.ms': '60000'  # 1 minute in milliseconds
                    }
                )
                await admin_client.create_topics([new_topic])
                print(f"Topic {TOPIC} created successfully")
            except Exception as e:
                print(f"Error creating topic {TOPIC}: {e}")
        else:
            print(f"Topic {TOPIC} already exists")
    finally:
        await admin_client.close()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    global producer
    # Startup
    await create_topic_if_not_exists()
    
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER)
    await producer.start()

    try:
        yield
    finally:
        # Shutdown
        if producer:
            await producer.stop()

app = FastAPI(lifespan=lifespan)

@app.post("/produce")
async def produce(message: str):
    assert producer is not None
    pid = os.getpid()
    payload = {
        "message": message,
        "process_id": pid
    }
    metadata = await producer.send_and_wait(
        TOPIC,
        value=json.dumps(payload).encode("utf-8"),
    )
    return {
        "status": "sent",
        "message": message,
        "process_id": pid,
        "partition": metadata.partition,
        "offset": metadata.offset,
    }

@app.get("/consume")
async def consume_messages(nb_messages: int = 5):
    """
    Consumes up to 5 messages from the Kafka topic on demand.
    """
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        group_id=f"my-group-{os.getpid()}", 
    )
    await consumer.start()
    messages: list[dict[str, object]] = []
    pid = os.getpid()
    try:
        async for msg in consumer:
            messages.append({
                "value": msg.value.decode(),
                "partition": msg.partition,
                "process_id": pid,
            })
            if len(messages) >= nb_messages:
                break
    finally:
        await consumer.stop()
    return {"messages": messages}


@app.post("/parse_pdf")
async def parse_pdf(file: UploadFile = File(...)):
    """
    Parse an uploaded PDF file, extract images and text from each page, send images to Kafka,
    and consume processed results from out-topic.
    """
    assert producer is not None
    
    if not file.filename or not file.filename.endswith('.pdf'):
        return {"error": "Please upload a valid PDF file"}
    
    # Read the file content
    content = await file.read()
    
    # Open PDF from bytes
    pdf_document = pymupdf.open(stream=content, filetype="pdf")
    
    total_pages = pdf_document.page_count
    image_uuids = []  # Store UUIDs of sent images
    text_content = []
    
    # Extract text and images from each page
    for page_num in range(total_pages):
        page = pdf_document[page_num]
        
        # Extract text
        text = page.get_text()
        text_content.append({
            "page": page_num + 1,
            "text": text
        })
        
        # Extract images
        image_list = page.get_images(full=True)
        
        # Process each image on the page
        for img_index, img in enumerate(image_list):
            xref = img[0]
            base_image = pdf_document.extract_image(xref)
            image_bytes = base_image["image"]
            
            # Encode image to base64
            image_base64 = base64.b64encode(image_bytes).decode('utf-8')
            
            # Generate UUID for this image
            image_id = str(uuid4())
            image_uuids.append(image_id)
            
            # Create message payload
            message = {
                "filename": f"{file.filename}_page_{page_num + 1}_img_{img_index + 1}",
                "id": image_id,
                "image_data": image_base64,
                "processing_deadline": time.time() + 15
            }
            
            # Send to Kafka topic "in-topic"
            await producer.send_and_wait(
                "in-topic",
                value=json.dumps(message).encode("utf-8")
            )
    
    pdf_document.close()
    
    # Consume messages from "out-topic" with matching UUIDs
    consumer = AIOKafkaConsumer(
        "out-topic",
        bootstrap_servers=KAFKA_BROKER,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        group_id=f"parser-group-{os.getpid()}",
    )
    await consumer.start()
    
    kafka_results = []
    image_uuids_set = set(image_uuids)
    max_wait_time = 20  # Maximum wait time in seconds
    start_time = time.time()
    
    try:
        while image_uuids_set and (time.time() - start_time) < max_wait_time:
            # Get messages during 1 second
            messages = await consumer.getmany(timeout_ms=1000)
            
            for topic_partition, msgs in messages.items():
                for msg in msgs:
                    try:
                        msg_data = json.loads(msg.value.decode())
                        msg_id = msg_data.get("id")
                        
                        if msg_id in image_uuids_set:
                            kafka_results.append(msg_data)
                            image_uuids_set.remove(msg_id)
                    except Exception as e:
                        print(f"Error processing message: {e}")
    finally:
        await consumer.stop()
    
    return {
        "filename": file.filename,
        "total_pages": total_pages,
        "text_content": text_content,
        "images_processed": len(image_uuids),
        "kafka_results": kafka_results
    }


@app.post("/ask_question_on_pdf")
async def ask_question_on_pdf(
    file: Annotated[UploadFile, File(...)],
    question: Annotated[str | None, Form()] = None,
    question_query: Annotated[str | None, Query(alias="question")] = None,
    stream: Annotated[bool, Query(description="Return SSE stream when true, JSON answer when false")] = True,
):
    """Stream an answer from Ollama using indexed PDF chunks as context."""
    effective_question = question or question_query

    if not effective_question:
        return {"error": "Please provide a question"}

    if not file.filename or not file.filename.lower().endswith(".pdf"):
        return {"error": "Please upload a valid PDF file"}

    pdf_bytes = await file.read()
    pdf_text = extract_text_from_pdf_bytes(pdf_bytes)

    if not pdf_text.strip():
        return {"error": "No readable text found in the PDF"}

    _, pdf_context = await run_in_threadpool(
        build_pdf_chunks_context,
        pdf_text,
        effective_question,
        file.filename,
    )

    if not pdf_context.strip():
        return {"error": "No readable text chunks found in the PDF"}

    prompt = (
        "Tu es un assistant utile. Utilise UNIQUEMENT les extraits PDF recuperes depuis Elasticsearch pour repondre a la question. "
        "Si la reponse n'est pas dans les extraits, dis clairement que tu ne sais pas. "
        "Reponds exclusivement en francais.\\n\\n"
        f"Extraits PDF recuperes:\n{pdf_context}\\n\\n"
        f"Question: {effective_question}"
    )

    if stream:
        return StreamingResponse(
            stream_ollama_generate(prompt),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    try:
        answer = await generate_ollama_text(prompt)
    except Exception as exc:
        return {"error": f"Error from Ollama ({type(exc).__name__}): {exc!r}"}

    return {"answer": answer}

