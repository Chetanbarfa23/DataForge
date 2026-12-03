import logging
import signal
import subprocess
import sys
import time
from pathlib import Path

import requests
from kafka import KafkaAdminClient


# =====================================================
# DATAFORGE CONFIGURATION
# =====================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
ELASTICSEARCH_URL = "http://localhost:9200"

MAX_RESTARTS = 3
MONITOR_INTERVAL = 5
STARTUP_GRACE_PERIOD = 5
STABLE_RUNTIME = 60

PRODUCER_COMMAND = [
    sys.executable,
    "-m",
    "src.streaming.product_producer",
]

SPARK_COMMAND = [
    sys.executable,
    "src/streaming/product_elasticsearch.py",
]

processes = {}


# =====================================================
# LOGGING
# =====================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)


# =====================================================
# CHECK KAFKA
# =====================================================

def check_kafka():

    admin = None

    try:
        admin = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            request_timeout_ms=5000,
        )

        admin.list_topics()

        logging.info("Kafka connection successful!")

        return True

    except Exception:
        logging.exception("Kafka is not available.")
        return False

    finally:
        if admin is not None:
            admin.close()


# =====================================================
# CHECK ELASTICSEARCH
# =====================================================

def check_elasticsearch():

    try:
        response = requests.get(
            ELASTICSEARCH_URL,
            timeout=5,
        )

        response.raise_for_status()

        logging.info("Elasticsearch connection successful!")

        return True

    except requests.RequestException:
        logging.exception("Elasticsearch is not available.")
        return False


# =====================================================
# START PROCESS
# =====================================================

def start_process(name, command):

    logging.info("Starting %s...", name)

    process = subprocess.Popen(
        command,
        cwd=PROJECT_ROOT,
    )

    time.sleep(STARTUP_GRACE_PERIOD)

    if process.poll() is not None:
        raise RuntimeError(
            f"{name} failed during startup. "
            f"Exit code: {process.returncode}"
        )

    processes[name] = {
        "process": process,
        "started_at": time.monotonic(),
        "restart_attempts": processes.get(name, {}).get(
            "restart_attempts", 0
        ),
    }

    logging.info("%s started successfully!", name)


# =====================================================
# MONITOR PROCESSES
# =====================================================

def monitor_processes():

    logging.info("DataForge streaming pipeline is running.")

    commands = {
        "Spark Streaming": SPARK_COMMAND,
        "Kafka Producer": PRODUCER_COMMAND,
    }

    while True:

        for name in list(processes):

            process_info = processes[name]
            process = process_info["process"]

            # Check whether process has stopped
            if process.poll() is not None:

                logging.warning(
                    "%s stopped unexpectedly. Exit code: %s",
                    name,
                    process.returncode,
                )

                runtime = (
                    time.monotonic() - process_info["started_at"]
                )

                attempts = process_info["restart_attempts"]

                # Reset attempts after stable execution
                if runtime >= STABLE_RUNTIME:
                    attempts = 0

                if attempts >= MAX_RESTARTS:
                    raise RuntimeError(
                        f"{name} exceeded maximum restart attempts."
                    )

                attempts += 1

                processes[name]["restart_attempts"] = attempts

                delay = min(2 ** attempts, 30)

                logging.warning(
                    "Restarting %s. Attempt %s/%s. "
                    "Waiting %s seconds.",
                    name,
                    attempts,
                    MAX_RESTARTS,
                    delay,
                )

                time.sleep(delay)

                try:
                    start_process(name, commands[name])

                except RuntimeError:
                    logging.exception(
                        "%s restart attempt %s failed.",
                        name,
                        attempts,
                    )

            else:

                # Reset counter after stable execution
                runtime = (
                    time.monotonic() - process_info["started_at"]
                )

                if runtime >= STABLE_RUNTIME:
                    processes[name]["restart_attempts"] = 0

        time.sleep(MONITOR_INTERVAL)


# =====================================================
# STOP PROCESSES
# =====================================================

def stop_processes():

    logging.info("Stopping DataForge streaming services...")

    for name, process_info in reversed(list(processes.items())):

        process = process_info["process"]

        if process.poll() is None:

            logging.info("Stopping %s...", name)

            process.send_signal(signal.SIGINT)

            try:
                process.wait(timeout=30)

            except subprocess.TimeoutExpired:

                logging.warning(
                    "%s did not stop gracefully. Forcing shutdown.",
                    name,
                )

                process.kill()
                process.wait()

    logging.info("All managed processes stopped.")


# =====================================================
# MAIN
# =====================================================

def main():

    logging.info("==========================================")
    logging.info("       DATAFORGE STREAMING MANAGER        ")
    logging.info("==========================================")

    if not check_kafka():
        raise RuntimeError("Please start Kafka first.")

    if not check_elasticsearch():
        raise RuntimeError("Please start Elasticsearch first.")

    try:

        # Start Spark first
        start_process(
            "Spark Streaming",
            SPARK_COMMAND,
        )

        # Start Kafka Producer
        start_process(
            "Kafka Producer",
            PRODUCER_COMMAND,
        )

        # Monitor and restart failed processes
        monitor_processes()

    finally:

        stop_processes()

        logging.info("DataForge Streaming Manager stopped.")


# =====================================================
# ENTRY POINT
# =====================================================

if __name__ == "__main__":

    try:
        main()

    except KeyboardInterrupt:
        logging.info("Shutdown requested by user.")

    except Exception:
        logging.exception("DataForge Streaming Manager failed.")
        sys.exit(1)