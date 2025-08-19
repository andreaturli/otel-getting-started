import asyncio
from aiokafka import AIOKafkaProducer

from opentelemetry.instrumentation.aiokafka import AIOKafkaInstrumentor

# Instrument kafka
AIOKafkaInstrumentor().instrument()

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
        print(f"Sending message to topic {topic_name}")
        await producer.send(topic_name, message)
        print(f"Message sent successfully")

    finally:
        # Stop the producer
        await producer.stop()


async def send_multiple_messages(topic_name, messages, bootstrap_servers='localhost:9092'):
    """
    Send multiple messages to a Kafka topic

    Args:
        topic_name (str): Name of the Kafka topic
        messages (list): List of messages to send
        bootstrap_servers (str): Kafka broker(s) address
    """
    # Create producer
    producer = AIOKafkaProducer(bootstrap_servers=bootstrap_servers)

    try:
        # Start the producer
        await producer.start()

        # Send all messages
        print(f"Sending {len(messages)} messages to topic {topic_name}")
        for i, message in enumerate(messages):
            # Convert string message to bytes if needed
            if isinstance(message, str):
                message = message.encode('utf-8')

            # Send message
            await producer.send(topic_name, message)
            print(f"Message {i + 1}/{len(messages)} sent")

        # Ensure all messages are delivered
        await producer.flush()
        print("All messages delivered successfully")

    finally:
        # Stop the producer
        await producer.stop()


# Example usage
if __name__ == "__main__":
    # Topic name
    TOPIC = "my-topic"

    # Example 1: Send a single message
    # asyncio.run(send_one_message(TOPIC, "Hello Kafka!"))

    # Example 2: Send multiple messages
    messages = [
        "Message 1",
        "Message 2",
        "Message 3",
        "Message 4",
        "Message 5"
    ]
    asyncio.run(send_multiple_messages(TOPIC, messages))