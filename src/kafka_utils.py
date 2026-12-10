"""Small helper shared by the producer and the consumer."""
import socket

from src import config


def ensure_broker_available():
    """Fail early with a clear message if nothing listens on the Kafka address.

    kafka-python 2.3 on macOS can raise an unclear 'ValueError: Invalid file object: None'
    when the broker is down, so we check the TCP port ourselves first.
    """
    host, port = config.KAFKA_SERVER.rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=3):
            return
    except OSError:
        raise RuntimeError(f"Kafka broker is not available at {config.KAFKA_SERVER}. "
                           "Start it first: docker start sis2-kafka (see README)") from None
