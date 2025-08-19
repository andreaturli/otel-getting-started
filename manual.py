import asyncio

import asyncpg
import logging
from aiohttp import web

from opentelemetry import trace
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    ConsoleSpanExporter,
)

provider = TracerProvider()
processor = BatchSpanProcessor(ConsoleSpanExporter())
provider.add_span_processor(processor)

# Sets the global default tracer provider
trace.set_tracer_provider(provider)

# Creates a tracer from the global tracer provider
tracer = trace.get_tracer("my.aiohttp.service")

# Handler functions
async def handle_root(request):
    # Get DB connection from app
    pool = request.app["db_pool"]

    # Use the connection to fetch data
    async with pool.acquire() as connection:
        # Increment visit counter
        result = await connection.fetchval(
            "UPDATE stats SET visit_count = visit_count + 1 RETURNING visit_count"
        )
        visit_count = result or 1


    # report a span of type producer with the default settings
    producer = AIOKafkaProducer(bootstrap_servers='localhost:9092')
    try:
        # Start the producer
        await producer.start()

        # Send message
        logger.info("Sending message to topic 'my-topic'")
        await producer.send_and_wait('my-topic', b'raw_bytes')
        logger.info("Message sent successfully")

    finally:
        # Stop the producer
        await producer.stop()

    # Get Kafka message count
    kafka_message_count = 0
    if request.app.get("kafka_consumer"):
        async with pool.acquire() as connection:
            kafka_message_count = (
                await connection.fetchval("SELECT COUNT(*) FROM kafka_messages") or 0
            )

    return web.Response(
        text=(
            f"Hello, welcome to the AIOHTTP server! "
            f"Visit count: {visit_count}, Kafka messages processed: {kafka_message_count}"
        )
    )


@tracer.start_as_current_span("init_db")
async def init_db():
    # Update these connection details to match your PostgreSQL instance
    pool = await asyncpg.create_pool(
        user="postgres",
        password="postgres",
        database="postgres",
        host="localhost",
        port=5432,
    )

    # Initialize required database tables
    async with pool.acquire() as conn:
        # Create the stats table
        await conn.execute('''
                           CREATE TABLE IF NOT EXISTS stats
                           (
                               id
                               SERIAL
                               PRIMARY
                               KEY,
                               visit_count
                               INTEGER
                               DEFAULT
                               0
                           )
                           ''')

        # Create the kafka_messages table
        await conn.execute('''
                           CREATE TABLE IF NOT EXISTS kafka_messages
                           (
                               id
                               SERIAL
                               PRIMARY
                               KEY,
                               topic
                               TEXT,
                               partition
                               INTEGER,
                               message_offset
                               INTEGER, -- Changed from 'offset' to 'message_offset'
                               key
                               TEXT,
                               value
                               TEXT,
                               received_at
                               TIMESTAMP
                               DEFAULT
                               CURRENT_TIMESTAMP
                           )
                           ''')

        # Initialize stats if needed
        await conn.execute('''
                           INSERT INTO stats (id, visit_count)
                           VALUES (1, 0) ON CONFLICT (id) DO NOTHING
                           ''')

    return pool


# Application startup/cleanup handlers
async def on_startup(app):
    # Create a connection pool
    app["db_pool"] = await init_db()
    logger.info("Database connection established")

    # Start Kafka consumer
    await start_kafka_consumer(app)


async def on_cleanup(app):
    # Close the connection pool
    await app["db_pool"].close()
    # Stop Kafka consumer
    await app["kafka_consumer"].stop()
    logger.info("Database connection and Kafka consumer closed")


# Kafka consumer setup
async def start_kafka_consumer(app):
    # Create consumer
    consumer = AIOKafkaConsumer(
        "my-topic",  # Update with your topic name
        bootstrap_servers="localhost:9092",  # Update with your Kafka broker address
        group_id="my-group",  # Consumer group ID
        auto_offset_reset="earliest",  # Start reading from the beginning of the topic
    )

    # Start the consumer
    try:
        await consumer.start()
        logger.info("Kafka consumer started")
        app["kafka_consumer"] = consumer

        # Start the background task to process messages
        app["kafka_task"] = asyncio.create_task(process_kafka_messages(app))
    except KafkaConnectionError:
        logger.error("Failed to connect to Kafka broker")
        # Continue without Kafka if it's not available
        app["kafka_consumer"] = None
        app["kafka_task"] = None


@tracer.start_as_current_span("process_kafka_messages")
async def process_kafka_messages(app):
    """Background task to process messages from Kafka"""
    consumer = app["kafka_consumer"]
    if not consumer:
        return

    try:
        async for msg in consumer:
            logger.info(
                f"Received message: topic={msg.topic} partition={msg.partition} "
                f"offset={msg.offset} key={msg.key} value={msg.value}"
            )

            pool = app["db_pool"]
            async with pool.acquire() as conn:
                await conn.execute(
                    """
                    INSERT INTO kafka_messages (topic, partition, message_offset, key, value)
                    VALUES ($1, $2, $3, $4, $5)
                    """,
                    msg.topic,
                    msg.partition,
                    msg.offset,
                    msg.key.decode("utf-8") if msg.key else None,
                    msg.value.decode("utf-8") if msg.value else None,
                )
    except asyncio.CancelledError:
        logger.info("Kafka message processing task cancelled")
    except Exception as e:
        logger.error(f"Error processing Kafka messages: {e}")
    finally:
        if consumer:
            await consumer.stop()


# Create and configure the application
async def init_app():
    app = web.Application()

    # Set up startup/cleanup signals
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)

    # Configure routes
    app.router.add_get("/", handle_root)

    return app


if __name__ == "__main__":
    app = asyncio.run(init_app())
    web.run_app(app, host="0.0.0.0", port=8081)
