#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "kafka-python",
# ]
# ///
import json
import random
import argparse
import time
import sys
from kafka import KafkaProducer
from kafka.errors import KafkaConnectionError, NoBrokersAvailable


def generate_rotor_data(rotor_id, temp_min, temp_max):
    """Generates a data point for a specific rotor."""
    # Simulate some fluctuation. You could make this more complex (e.g., sine waves, noise)
    temperature_raw = random.uniform(temp_min, temp_max)

    # Rotor temperatures might not need extreme precision, 2 decimal places is often sufficient.
    # Your original sample had "sensor_temperature_celsius": 36.2785949298
    # Adjust rounding if you need higher precision.
    temperature = round(temperature_raw, 2)

    current_time_ms = int(time.time() * 1000)

    message = {
        "sensor_id": rotor_id,  # Using "sensor_id" to match your Telegraf/Grafana setup
        "sensor_temperature_celsius": temperature,
        "event_timestamp": current_time_ms,  # Timestamp from the source (this rotor)
    }
    return message


def main():
    parser = argparse.ArgumentParser(
        description="Simulate a single rotor and send temperature data to a Kafka topic.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--rotor-id",
        type=str,
        required=True,
        help="Unique ID for this rotor instance (e.g., ROTOR_001).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default="localhost:9092",
        help="Comma-separated list of Kafka broker addresses.",
    )
    parser.add_argument(
        "--topic",
        type=str,
        default="temperature",
        help="Kafka topic to send messages to.",
    )
    parser.add_argument(
        "--temp-min",
        type=float,
        default=50.0,  # Adjusted for a rotor's typical operating temperature
        help="Minimum simulated temperature in Celsius.",
    )
    parser.add_argument(
        "--temp-max",
        type=float,
        default=95.0,  # Adjusted for a rotor's typical operating temperature
        help="Maximum simulated temperature in Celsius.",
    )
    parser.add_argument(
        "-i",
        "--interval",
        type=float,
        default=1.0,
        help="Interval in seconds between sending messages.",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Enable verbose output (print every message sent).",
    )

    args = parser.parse_args()

    producer = None
    try:
        # Configure producer with retries for resilience
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap_servers.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=5,  # Number of retries for sending a message
            acks="all",  # Wait for all in-sync replicas to acknowledge
        )
        if args.verbose:
            print(
                f"Successfully connected to Kafka brokers at {args.bootstrap_servers}"
            )
    except NoBrokersAvailable:
        print(
            f"Error: Could not connect to Kafka brokers at '{args.bootstrap_servers}'. "
            "Please check the address and ensure Kafka is running and accessible.",
            file=sys.stderr,
        )
        sys.exit(1)
    except Exception as e:
        print(
            f"An unexpected error occurred while connecting to Kafka: {e}",
            file=sys.stderr,
        )
        sys.exit(1)

    print(
        f"Simulating rotor '{args.rotor_id}', sending data to topic '{args.topic}' "
        f"on brokers '{args.bootstrap_servers}' every {args.interval:.2f}s."
    )
    print("Press Ctrl+C to stop.")

    msg_count = 0
    try:
        while True:
            message = generate_rotor_data(
                args.rotor_id, args.temp_min, args.temp_max
            )

            try:
                future = producer.send(args.topic, value=message)
                # future.get(timeout=10) # Optional: block until sent or timeout
                msg_count += 1
                if args.verbose:
                    print(f"Sent: {message}")
                else:
                    # Print a dot for every 10 messages or simple progress
                    if msg_count % 10 == 0:
                        sys.stdout.write(".")
                        sys.stdout.flush()

            except KafkaConnectionError as e:
                # Producer has retries, so this might indicate a more persistent issue.
                print(
                    f"\nWarning: Kafka connection error: {e}. Will continue trying.",
                    file=sys.stderr,
                )
                # Potentially re-initialize producer or add a longer backoff if errors persist.
                # For now, rely on KafkaProducer's internal retries.
                time.sleep(
                    args.interval * 2
                )  # Wait a bit longer before next attempt
            except Exception as e:
                print(f"\nError sending message: {e}", file=sys.stderr)

            time.sleep(args.interval)

    except KeyboardInterrupt:
        print("\nShutting down simulator...")
    finally:
        if producer:
            print("\nFlushing final messages and closing Kafka producer...")
            try:
                producer.flush(timeout=10000)  # Wait up to 10s for flush
            except Exception as e:
                print(f"Error during producer flush: {e}", file=sys.stderr)
            finally:
                producer.close()
            print("Producer closed.")


if __name__ == "__main__":
    main()
