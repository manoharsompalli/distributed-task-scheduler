import os
import time
import pika


MAX_RETRY = 3


class RabbitMQConnectionManager:
    def __init__(self, vhost=None):
        self._host = os.getenv("RABBITMQ_HOST")
        self._port = os.getenv("RABBITMQ_PORT")
        self._vhost = vhost or "/image_processing"
        self._username = os.getenv("RABBITMQ_USER")
        self._password = os.getenv("RABBITMQ_PASSWORD")
        self._connection = None
        self._channel = None
        self._is_connected = False
        self._closing = False

    def connect(self):
        if self._connection and self._connection.is_open:
            return True
        retries = 0
        while not self._is_connected and not self._closing and retries < MAX_RETRY:
            try:
                credentials = pika.PlainCredentials(self._username, self._password)

                self._connection = pika.BlockingConnection(
                    pika.ConnectionParameters(
                        host=self._host,
                        port=self._port,
                        virtual_host=self._vhost,
                        credentials=credentials, # Pass credentials here
                        heartbeat=60
                    )
                )
                self._channel = self._connection.channel()
                self._is_connected = True
                print("[RabbitMQConnectionManager] Successfully connected to RabbitMQ and opened channel.")
                return True
            except pika.exceptions.AMQPConnectionError as e:
                print(f"[RabbitMQConnectionManager] Connection failed: {e}. Retrying in 5s.")
                time.sleep(5)
                retries += 1
            except Exception as e:
                print(f"[RabbitMQConnectionManager] Unexpected error during connect: {e}")
                self._closing = True  # Stop retrying on unexpected errors
        return False

    def get_channel(self):
        if not self._connection or not self._connection.is_open or not self._channel or not self._channel.is_open:
            if not self.connect():
                raise ConnectionError("Failed to establish RabbitMQ connection.")
        return self._channel

    def basic_publish(self, exchange, routing_key, body, properties=None):
        try:
            channel = self.get_channel()
            channel.basic_publish(
                exchange=exchange,
                routing_key=routing_key,
                body=body,
                properties=properties
            )
        except Exception as e:
            print(f"[RabbitMQConnectionManager] Publish failed (ConnectionError): {e}. Message not sent.")
            print(e)


producer = RabbitMQConnectionManager()
