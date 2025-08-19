import asyncio
import json
import logging

from aiokafka import AIOKafkaProducer, AIOKafkaConsumer

# Configure logging
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger(__name__)

async def send_one_message(topic_name, message, bootstrap_servers='localhost:9092'):
    """
    Send a single message to a Kafka topic

    Args:
        topic_name (str): Name of the Kafka topic
        message (str or bytes): Message to send
        bootstrap_servers (str): Kafka broker(s) address
    """
    # Convert string message to bytes if needed
    if isinstance(message, str):
        message = message.encode('utf-8')

    # Create producer
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap_servers)

    try:
        # Start the producer
        await producer.start()

        # Send message
        logger.info(f"Sending message to topic {topic_name}")
        await producer.send(topic_name, message)
        logger.info(f"Message sent successfully")

    finally:
        # Stop the producer
        await producer.stop()

async def consume_messages():
    # Create a consumer instance
    consumer = AIOKafkaConsumer(
        'my-topic',  # topic name
        bootstrap_servers='localhost:9092',  # Kafka broker(s)
        group_id='my-group',  # Consumer group ID
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))  # Deserialize JSON messages
    )

    # Start the consumer
    await consumer.start()

    try:
        # Consume messages
        async for msg in consumer:
            print(f"Received message:")
            print(f"Topic: {msg.topic}")
            print(f"Partition: {msg.partition}")
            print(f"Offset: {msg.offset}")
            print(f"Key: {msg.key}")
            print(f"Value: {msg.value}")
            print("------------------------")

            # Process the message here
            # Add your business logic

    except Exception as e:
        logger.error(f"Error: {e}")
    finally:
        # Stop the consumer
        await consumer.stop()

# Example usage
if __name__ == "__main__":
    # Topic name
    TOPIC = "my-topic"
    # Message to send
    MESSAGE = "Hello, Kafka!"
    # Send a single message
    asyncio.run(send_one_message(TOPIC, MESSAGE))
    # Consume messages
    asyncio.run(consume_messages())
