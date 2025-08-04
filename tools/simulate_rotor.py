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
import signal
from kafka import KafkaProducer
from kafka.errors import KafkaConnectionError, NoBrokersAvailable


class GracefulShutdown:
    stop_requested = False

    def __init__(self):
        signal.signal(signal.SIGINT, self._handle_shutdown)
        signal.signal(signal.SIGTERM, self._handle_shutdown)

    def _handle_shutdown(self, _signum, _frame):
        self.stop_requested = True
        print("\nShutdown requested. Stopping gracefully...")


class SensorSimulator:
    """Keeps track of the last temperature and produces new readings with small drift."""

    def __init__(
        self,
        rotor_id: str,
        temp_min: float,
        temp_max: float,
        drift_std_frac: float = 0.01,
        bias_strength: float = 0.4,
    ):
        self.rotor_id = rotor_id
        self.temp_min = temp_min
        self.temp_max = temp_max
        self.bias_strength = bias_strength
        # Start at the exact center of the range
        self.last_temp = (temp_min + temp_max) / 2
        # Standard deviation for drift as a fraction of the full range
        self.drift_std = (temp_max - temp_min) * drift_std_frac
        random.seed(rotor_id)  # Seed random generator for reproducibility

    def generate(self):
        """Produce the next temperature reading."""
        # Calculate bias towards center of temperature range
        center = (self.temp_max + self.temp_min) / 2
        distance_from_center = (self.last_temp - center) / (
            (self.temp_max - self.temp_min) / 2
        )
        bias = -self.bias_strength * distance_from_center * self.drift_std

        # Add biased Gaussian drift
        drift = random.gauss(bias, self.drift_std)
        new_temp = self.last_temp + drift
        # Clip to allowable range
        new_temp = max(self.temp_min, min(self.temp_max, new_temp))
        # Round for readability
        temp_rounded = round(new_temp, 2)
        self.last_temp = new_temp

        return {
            "sensor_id": self.rotor_id,
            "sensor_temperature_celsius": temp_rounded,
        }


def main():
    parser = argparse.ArgumentParser(
        description="Simulate a single rotor and send temperature data to a Kafka topic.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--rotor-id",
        type=str,
        required=True,
        help="Unique ID for this rotor (e.g., ROTOR_001).",
    )
    parser.add_argument(
        "--bootstrap-servers",
        type=str,
        default="localhost:9092",
        help="Kafka broker addresses.",
    )
    parser.add_argument(
        "--topic", type=str, default="temperature", help="Kafka topic."
    )
    parser.add_argument(
        "--temp-min", type=float, default=50.0, help="Min temperature (°C)."
    )
    parser.add_argument(
        "--temp-max", type=float, default=100.0, help="Max temperature (°C)."
    )
    parser.add_argument(
        "--drift-frac",
        type=float,
        default=0.01,
        help="Drift σ as fraction of (max−min).",
    )
    parser.add_argument(
        "--bias-strength",
        type=float,
        default=0.3,
        help="Strength of bias towards center (0.0=no bias, 1.0=strong bias).",
    )
    parser.add_argument(
        "-i",
        "--interval",
        type=float,
        default=1.0,
        help="Seconds between messages.",
    )
    parser.add_argument(
        "-v", "--verbose", action="store_true", help="Print every message."
    )
    parser.add_argument(
        "--duration",
        type=int,
        help="Generate historical data for this many seconds before starting real-time simulation.",
    )
    args = parser.parse_args()

    try:
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap_servers.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=5,
            acks="all",
        )
        if args.verbose:
            print(f"Connected to Kafka at {args.bootstrap_servers}")
    except (NoBrokersAvailable, KafkaConnectionError) as e:
        print(
            f"Error: cannot connect to Kafka brokers at {args.bootstrap_servers}: {e}",
            file=sys.stderr,
        )
        sys.exit(1)

    sim = SensorSimulator(
        args.rotor_id,
        args.temp_min,
        args.temp_max,
        args.drift_frac,
        args.bias_strength,
    )
    print(
        f"Simulating '{args.rotor_id}' → topic '{args.topic}' every {args.interval}s (drift frac={args.drift_frac}, bias strength={args.bias_strength})"
    )

    graceful_shutdown = GracefulShutdown()
    try:
        # Generate historical data if duration is specified
        if args.duration:
            current_time = time.time()
            start_time = current_time - args.duration
            total_messages = int(args.duration / args.interval)

            print(
                f"Generating {total_messages} historical messages over {args.duration} seconds..."
            )

            for i in range(total_messages):
                if graceful_shutdown.stop_requested:
                    break

                timestamp = start_time + (i * args.interval)
                timestamp_ms = int(timestamp * 1000)
                message = sim.generate()

                try:
                    producer.send(
                        args.topic, value=message, timestamp_ms=timestamp_ms
                    )
                    if args.verbose:
                        print(
                            f"Historical: {message} (timestamp: {timestamp_ms})"
                        )
                except KafkaConnectionError as e:
                    print(
                        f"\nWarning: Kafka connection issue during historical generation: {e}",
                        file=sys.stderr,
                    )
                except Exception as e:
                    print(
                        f"\nError sending historical message: {e}",
                        file=sys.stderr,
                    )

            print(
                f"Historical data generation complete. Starting real-time simulation..."
            )

        # Continue with real-time simulation
        while not graceful_shutdown.stop_requested:
            message = sim.generate()
            try:
                producer.send(args.topic, value=message)
                if args.verbose:
                    print(f"Real-time: {message}")
            except KafkaConnectionError as e:
                print(
                    f"\nWarning: Kafka connection issue: {e}", file=sys.stderr
                )
                time.sleep(args.interval * 2)
            except Exception as e:
                print(f"\nError sending message: {e}", file=sys.stderr)

            time.sleep(args.interval)
    finally:
        print("\nFlushing and closing producer...")
        producer.flush(timeout=10)
        producer.close()
        print("Producer closed.")


if __name__ == "__main__":
    main()
