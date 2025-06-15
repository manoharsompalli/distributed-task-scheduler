import time
import os
import sys
import pika
from concurrent.futures import ProcessPoolExecutor
from utils import generate_thumbnails, apply_watermark, extract_metadata, apply_operations


bindings = [
    {
        "exchange": "image.events",
        "queue": "image.uploaded.thumbnails.queue",
        "routing_key": "image.uploaded.#",
        "call_back": generate_thumbnails
    },
    {
        "exchange": "image.events",
        "queue": "image.uploaded.watermarks.queue",
        "routing_key": "image.uploaded.#",
        "call_back": apply_watermark
    },
    {
        "exchange": "image.events",
        "queue": "image.uploaded.metadata.queue",
        "routing_key": "image.uploaded.#",
        "call_back": extract_metadata
    },
    {
        "exchange": "image.events",
        "queue": "image.uploaded.priority.queue",
        "routing_key": "image.uploaded.priority",
        "call_back": apply_operations
    }
]


class SimpleProcessConsumer:
    def __init__(self, amqp_url, queue_name, routing_key, exchange_name, exchange_type, callback_func):
        self.amqp_url = amqp_url
        self.queue_name = queue_name
        self.routing_key = routing_key
        self.exchange_name = exchange_name
        self.exchange_type = exchange_type
        self.callback_func = callback_func
        self.connection = None
        self.channel = None

        # Parse the URL once to get host, port, credentials
        parsed_url = pika.URLParameters(self.amqp_url)
        self.host = parsed_url.host
        self.port = parsed_url.port
        self.user = parsed_url.credentials.username
        self.password = parsed_url.credentials.password
        # The virtual host will be explicitly set, not from parsed_url.virtual_host
        # It's crucial that this string is exactly '/image_processing'
        self.explicit_vhost = '/image_processing' # <-- ENSURE THIS IS THE CORRECT STRING

        print(f"[Consumer {self.queue_name} Init]: AMQP URL received: '{self.amqp_url}'")


    def on_message_callback(self, ch, method, properties, body):
        try:
            decoded_body = body.decode()
            print(f"on_message_callback decoded_body {decoded_body}")
            self.callback_func(decoded_body)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            print(f"[Consumer {self.queue_name} ERROR]: Error processing message: {e}")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


    def run(self):
        try:
            print(f"Consumer {self.queue_name}: Attempting to connect to RabbitMQ...")

            # --- CRITICAL CHANGE HERE ---
            credentials = pika.PlainCredentials(self.user, self.password)
            params = pika.ConnectionParameters(
                host=self.host,
                port=self.port,
                virtual_host=self.explicit_vhost, # <-- Use the explicitly defined, correct vhost
                credentials=credentials,
                heartbeat=600 # Good practice for long-lived connections
            )
            print(f"DEBUG: Connecting with pika.ConnectionParameters. Explicit Virtual Host: '{params.virtual_host}'")
            # --- END CRITICAL CHANGE ---

            self.connection = pika.BlockingConnection(params)
            print(f"Consumer {self.queue_name}: Successfully connected to RabbitMQ.")
            self.channel = self.connection.channel()
            print(f"Consumer {self.queue_name}: Channel opened.")

            self.channel.exchange_declare(exchange=self.exchange_name, exchange_type=self.exchange_type, durable=True)
            self.channel.queue_declare(queue=self.queue_name, durable=True)
            self.channel.queue_bind(exchange=self.exchange_name, queue=self.queue_name, routing_key=self.routing_key)


            self.channel.basic_qos(prefetch_count=1)
            self.channel.basic_consume(queue=self.queue_name, on_message_callback=self.on_message_callback,
                                       auto_ack=False)

            self.channel.start_consuming()

        except pika.exceptions.AMQPConnectionError as e:
            print(f"Consumer {self.queue_name}: AMQP Connection Error: {e}")
            sys.exit(1)
        except KeyboardInterrupt:
            print(f"Consumer {self.queue_name}: KeyboardInterrupt received, stopping.")
            pass
        except Exception as e:
            print(f"Consumer {self.queue_name}: Unexpected error in run: {e}")
            sys.exit(1)
        finally:
            if self.connection and not self.connection.is_closed:
                print(f"Consumer {self.queue_name}: Closing RabbitMQ connection.")
                self.connection.close()
            else:
                print(f"Consumer {self.queue_name}: Connection already closed or never opened.")


def run_consumer_in_process(binding_config, amqp_url):
    consumer = SimpleProcessConsumer(
        amqp_url=amqp_url,
        queue_name=binding_config["queue"],
        routing_key=binding_config["routing_key"],
        exchange_name=binding_config["exchange"],
        exchange_type=binding_config.get("exchange_type", "topic"),
        callback_func=binding_config["call_back"]
    )
    consumer.run()


if __name__ == '__main__':
    max_workers = 4
    VIRTUAL_HOST = '/image_processing' # This is still the correct source of the vhost string

    required_env_vars = ["RABBITMQ_USER", "RABBITMQ_PASSWORD", "RABBITMQ_HOST", "RABBITMQ_PORT"]
    for var in required_env_vars:
        if not os.getenv(var):
            print(f"ERROR: Environment variable {var} not set. Exiting.")
            sys.exit(1)

    futures = []
    with ProcessPoolExecutor(max_workers=max_workers) as executor:
        for binding in bindings:
            amqp_url = (
                f'amqp://{os.getenv("RABBITMQ_USER")}:'
                f'{os.getenv("RABBITMQ_PASSWORD")}@'
                f'{os.getenv("RABBITMQ_HOST")}:'
                f'{os.getenv("RABBITMQ_PORT")}'
                f'{VIRTUAL_HOST}'
            )
            print(f"Main Process: Prepared AMQP URL for {binding['queue']}: '{amqp_url}'")
            future = executor.submit(run_consumer_in_process, binding, amqp_url)
            futures.append(future)

        while True:
            for i, future in enumerate(futures):
                if future.done():
                    if future._exception:
                        print(f"ERROR: Consumer for {bindings[i]['queue']} crashed: {future._exception}")
                        try:
                            future.result() # Re-raise to get full traceback
                        except Exception as e:
                            print(f"Full traceback for consumer crash: {e}")
                    else:
                        print(f"WARNING: Consumer for {bindings[i]['queue']} finished unexpectedly.")
            time.sleep(5)
