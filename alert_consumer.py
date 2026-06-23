
import os
import json
from datetime import datetime

from confluent_kafka import Consumer
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
ALERT_TOPIC = os.getenv('ALERT_TOPIC', 'traffic_alerts')
RED = '\033[91m'
YELLOW = '\033[93m'
RESET = '\033[0m'
BOLD = '\033[1m'


def format_alert(alert: dict) -> str:
  
    alert_type = alert.get('alert_type', 'unknown')
    zone = alert.get('zone', 'unknown-zone')
    alert_time = alert.get('alert_time', '')
    detail = alert.get('detail', '')

    if alert_type == 'incident':
        device_id = alert.get('device_id', 'unknown-device')
        return (
            f"{RED}{BOLD}[EMERGENCY]{RESET} {alert_time} | zone={zone} | "
            f"vehicle={device_id} | type={detail}"
        )
    elif alert_type == 'congestion':
        return (
            f"{YELLOW}{BOLD}[CONGESTION]{RESET} {alert_time} | zone={zone} | {detail}"
        )
    else:
        return f"[ALERT] {alert}"


def main():
    consumer_config = {
        'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
        'group.id': 'alert-console-consumer',
        'auto.offset.reset': 'latest',
        'enable.auto.commit': True,
    }

    consumer = Consumer(consumer_config)
    consumer.subscribe([ALERT_TOPIC])

    print(f"Listening for alerts on Kafka topic '{ALERT_TOPIC}'... (Ctrl+C to stop)")
    print("-" * 70)

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue
            if msg.error():
                print(f"[CONSUMER ERROR] {msg.error()}")
                continue

            try:
                alert = json.loads(msg.value().decode('utf-8'))
                print(format_alert(alert))
            except (json.JSONDecodeError, UnicodeDecodeError) as e:
              
                print(f"[WARN] Could not parse message: {e}")

    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
