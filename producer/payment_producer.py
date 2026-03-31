import json
import time
import random
import hashlib
import argparse
from datetime import datetime, timezone
from faker import Faker
from confluent_kafka import Producer
from dotenv import load_dotenv
import os

# load_dotenv() reads your .env file and puts values into os.getenv()
load_dotenv()

fake = Faker()

# ─── CONFIG ──────────────────────────────────────────────────────────────────
# os.getenv reads from .env file. The second argument is the default
# value if the variable is not found in .env
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'localhost:9092')
TOPIC_RAW    = os.getenv('KAFKA_TOPIC_RAW', 'payments.raw')

# ─── PAYMENT FIELD OPTIONS ───────────────────────────────────────────────────
CURRENCIES = ['USD', 'EUR', 'GBP', 'INR', 'AED', 'SGD']

CHANNELS   = ['POS', 'ONLINE', 'ATM', 'MOBILE', 'CONTACTLESS']

# APPROVED appears 3 times so it's picked 60% of the time
# DECLINED appears 2 times so it's picked 40% of the time
AUTH_RESULTS = ['APPROVED', 'APPROVED', 'APPROVED', 'DECLINED', 'DECLINED']

# MCC = Merchant Category Code (industry standard codes)
# 5411 = Grocery, 5812 = Restaurant, 4111 = Transport, etc.
MCC_CODES = ['5411', '5812', '5999', '4111', '7011', '5912', '5732']

# These merchants are blacklisted — fraud rule 4 will flag them
# We intentionally include them so we can test fraud detection later
BLACKLISTED_MERCHANTS = ['M00666', 'M00999', 'M00777']

# Locations paired with country codes
# Country codes are used later for the cross-border fraud rule
LOCATIONS = [
    ('New York, USA',     'US'),
    ('London, UK',        'GB'),
    ('Mumbai, India',     'IN'),
    ('Dubai, UAE',        'AE'),
    ('Singapore',         'SG'),
    ('Paris, France',     'FR'),
    ('Sydney, Australia', 'AU'),
    ('Toronto, Canada',   'CA'),
]


# ─── GENERATOR FUNCTIONS ─────────────────────────────────────────────────────

def generate_card_hash():
    """
    In real life, we never store actual card numbers.
    We store a hash (one-way scramble) of the card number.
    Here we fake a card number then hash it to simulate that.
    """
    fake_card_number = str(random.randint(4000000000000000, 4999999999999999))
    return hashlib.sha256(fake_card_number.encode()).hexdigest()[:16]


def generate_transaction_id():
    """
    Generates IDs like: TXN3a9f2b1c
    lexify replaces each ? with a random letter from the given set
    """
    return 'TXN' + fake.lexify('????????', letters='0123456789abcdef')


def generate_merchant_id():
    """
    90% of the time: a normal random merchant like M45231
    5% of the time: a blacklisted merchant (to test fraud rule 4)
    5% of the time: a high-range merchant
    """
    roll = random.random()
    if roll < 0.05:
        return random.choice(BLACKLISTED_MERCHANTS)
    return 'M' + str(random.randint(10000, 99999))


def generate_amount():
    """
    Realistic payment amount distribution:
    - 80% of transactions: small amounts $5 to $500 (daily spending)
    - 17% of transactions: medium amounts $500 to $5000 (big purchases)
    -  3% of transactions: very high amounts $10001+ (triggers fraud rule 1)
    """
    roll = random.random()
    if roll < 0.80:
        return round(random.uniform(5, 500), 2)
    elif roll < 0.97:
        return round(random.uniform(500, 5000), 2)
    else:
        # This will trigger the High Amount fraud rule (amount > 10000)
        return round(random.uniform(10001, 50000), 2)


def generate_payment_event():
    """
    Builds one complete payment event dictionary.
    This matches exactly the schema the project requires.
    """
    location, country_code = random.choice(LOCATIONS)

    return {
        'transaction_id': generate_transaction_id(),
        'ts_event':       datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
        'card_hash':      generate_card_hash(),
        'merchant_id':    generate_merchant_id(),
        'amount':         generate_amount(),
        'currency':       random.choice(CURRENCIES),
        'mcc':            random.choice(MCC_CODES),
        'channel':        random.choice(CHANNELS),
        'auth_result':    random.choice(AUTH_RESULTS),
        'location':       location,
        'country_code':   country_code,
    }


# ─── KAFKA DELIVERY CALLBACK ─────────────────────────────────────────────────

def delivery_report(err, msg):
    """
    Kafka calls this function automatically after EACH message is sent.
    If err is None = message delivered successfully
    If err is not None = delivery failed, print the error
    """
    if err is not None:
        print(f'  ✗ FAILED to deliver message: {err}')


# ─── MAIN PRODUCER LOOP ──────────────────────────────────────────────────────

def run_producer(speed='normal', max_messages=None):
    """
    Main function that runs the producer loop.

    speed options:
      'slow'   = 1 message per second   (good for watching/learning)
      'normal' = 10 messages per second  (default)
      'fast'   = 100 messages per second (stress testing)

    max_messages:
      None = run forever until Ctrl+C
      50   = stop after exactly 50 messages
    """

    # Map speed name to sleep delay between messages
    delays = {
        'slow':   1.0,
        'normal': 0.1,
        'fast':   0.01
    }
    delay = delays.get(speed, 0.1)

    # Create the Kafka Producer
    # bootstrap.servers = where to find Kafka
    # client.id = a name for this producer (shows in Kafka UI)
    producer = Producer({
        'bootstrap.servers': KAFKA_BROKER,
        'client.id':         'payments-producer',
        'retries':           3,
        'retry.backoff.ms':  500,
    })

    print(f'')
    print(f'  Payments Producer Started')
    print(f'  Kafka broker : {KAFKA_BROKER}')
    print(f'  Topic        : {TOPIC_RAW}')
    print(f'  Speed        : {speed} ({int(1/delay)} msg/sec)')
    print(f'  Max messages : {max_messages if max_messages else "unlimited"}')
    print(f'  Press Ctrl+C to stop')
    print(f'  ' + '─' * 75)
    print(f'  {"#":<7} {"Transaction ID":<18} {"Amount":>12}  {"Currency":<5} {"Merchant":<8} {"Result":<10} {"Location"}')
    print(f'  ' + '─' * 75)

    count = 0
    try:
        while True:
            # Generate one payment event
            event = generate_payment_event()

            # Convert dict to JSON string — Kafka sends bytes/strings, not dicts
            payload = json.dumps(event)

            # Send to Kafka
            # key = card_hash ensures all transactions from the same card
            #       go to the same partition (important for velocity detection later)
            producer.produce(
                topic    = TOPIC_RAW,
                key      = event['card_hash'],
                value    = payload,
                callback = delivery_report
            )

            # poll(0) triggers the delivery_report callback
            # without this, callbacks never fire
            producer.poll(0)

            count += 1

            # Flag suspicious transactions in the console output
            flag = ''
            if event['amount'] > 10000:
                flag = '  ⚠ HIGH AMOUNT'
            elif event['merchant_id'] in BLACKLISTED_MERCHANTS:
                flag = '  ⚠ BLACKLISTED MERCHANT'
            elif event['auth_result'] == 'DECLINED':
                flag = '  ✗ DECLINED'

            print(
                f'  [{count:05d}] '
                f'{event["transaction_id"]:<18} '
                f'{event["amount"]:>12.2f}  '
                f'{event["currency"]:<5} '
                f'{event["merchant_id"]:<8} '
                f'{event["auth_result"]:<10} '
                f'{event["location"]}'
                f'{flag}'
            )

            # Stop if we hit max_messages
            if max_messages and count >= max_messages:
                print(f'\n  Reached max_messages ({max_messages}). Stopping.')
                break

            time.sleep(delay)

    except KeyboardInterrupt:
        print(f'\n  Stopped by user after {count} messages.')

    finally:
        # flush() waits until ALL buffered messages are actually sent to Kafka
        # Never skip this — without it, last few messages may be lost
        print('  Flushing remaining messages to Kafka...')
        producer.flush()
        print('  Done. All messages delivered.')


# ─── ENTRY POINT ─────────────────────────────────────────────────────────────

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Payments Event Producer')
    parser.add_argument(
        '--speed',
        choices=['slow', 'normal', 'fast'],
        default='normal',
        help='How fast to send messages (default: normal = 10/sec)'
    )
    parser.add_argument(
        '--max',
        type=int,
        default=None,
        help='Stop after N messages. Default: run forever'
    )
    args = parser.parse_args()
    run_producer(speed=args.speed, max_messages=args.max)