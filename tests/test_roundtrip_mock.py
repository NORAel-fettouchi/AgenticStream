"""Producer -> consumer through librdkafka's in-memory mock broker.

No Docker needed. This does NOT replace the end-to-end test on the real broker.
"""
import time

from confluent_kafka import Consumer, Producer

from ingestion.consumers.raw_consumer import consumer_config, handle_message
from ingestion.producers.sample_producer import build_event, producer_config, publish


def test_round_trip_with_mock_broker():
    config = producer_config("unused:9092")
    config["test.mock.num.brokers"] = 1
    producer = Producer(config)
    brokers = producer.list_topics(timeout=10).brokers.values()
    servers = ",".join(f"{b.host}:{b.port}" for b in brokers)

    event = build_event()
    publish(producer, event)

    consumer = Consumer(consumer_config(servers, "mock-test"))
    consumer.subscribe(["data.raw"])
    received, deadline = None, time.monotonic() + 30
    try:
        while received is None and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message is not None and not message.error():
                received = handle_message(message)
    finally:
        consumer.close()
    assert received == event
