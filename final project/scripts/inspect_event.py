"""Read recent requests without joining the worker group or changing offsets."""

import argparse
import asyncio
import json

from aiokafka import AIOKafkaConsumer

from clients.kafka import bootstrap_servers
from moderation_events import REQUESTS_TOPIC


async def find_event(request_id: str) -> dict | None:
    async with AIOKafkaConsumer(
        REQUESTS_TOPIC, auto_offset_reset="earliest",
        bootstrap_servers=bootstrap_servers(), group_id=None, enable_auto_commit=False,
    ) as consumer:
        topics = list(consumer.assignment())
        if not topics:
            return None
        starts = await consumer.beginning_offsets(topics)
        for topic, end in (await consumer.end_offsets(topics)).items():
            consumer.seek(topic, max(starts[topic], end - 50))

        while batches := await consumer.getmany(timeout_ms=1500):
            for batch in batches.values():
                for message in reversed(batch):
                    if dict(message.headers).get("trace_id") == request_id.encode():
                        return {
                            "topic": message.topic,
                            "partition": message.partition,
                            "offset": message.offset,
                            "trace_id": request_id,
                            "payload": json.loads(message.value),
                        }
        return None


async def main(request_id: str) -> None:
    async with asyncio.timeout(10):
        event = await find_event(request_id)
    if event is None:
        raise SystemExit("No matching events in the last 50 messages per partition")
    print(json.dumps(event, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("request_id")
    asyncio.run(main(parser.parse_args().request_id))
