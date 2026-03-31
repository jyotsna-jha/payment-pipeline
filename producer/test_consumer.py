import json
from confluent_kafka import Consumer
from dotenv import load_dotenv
import os

load_dotenv()

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
TOPIC_RAW    = os.getenv('KAFKA_TOPIC_RAW', 'payments.raw')

# Create consumer with a group ID
# auto.offset.reset = 'earliest' means read from the very beginning
# if this consumer group has never read before
consumer = Consumer({
    'bootstrap.servers': KAFKA_BROKER,
    'group.id':          'test-consumer-group',
    'auto.offset.reset': 'earliest',
})

consumer.subscribe([TOPIC_RAW])

print(f'Listening to topic: {TOPIC_RAW}')
print(f'Press Ctrl+C to stop')
print('─' * 60)

count = 0
try:
    while True:
        # poll() waits up to 1 second for a message
        # returns None if no message arrived in that time
        msg = consumer.poll(timeout=1.0)

        if msg is None:
            continue  # no message yet, keep waiting

        if msg.error():
            print(f'Error: {msg.error()}')
            continue

        # Decode bytes → string → dict
        event = json.loads(msg.value().decode('utf-8'))
        count += 1

        print(
            f'[{count:04d}] '
            f'Partition={msg.partition()} '
            f'Offset={msg.offset():<6} '
            f'{event["transaction_id"]} | '
            f'${event["amount"]:>10.2f} {event["currency"]} | '
            f'{event["merchant_id"]} | '
            f'{event["auth_result"]}'
        )

except KeyboardInterrupt:
    print(f'\nTotal messages read: {count}')
finally:
    consumer.close()