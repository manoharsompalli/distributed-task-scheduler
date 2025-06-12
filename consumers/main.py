import time
import os
import sys
from concurrent.futures import ProcessPoolExecutor
from utils import generate_thumbnails, apply_watermark, extract_metadata, apply_operations
# setup process for each and add call back to each function


bindings = [
    {
        "exchange": "image.events",
        "vhost": "/image_processing",
        "queue": "image.uploaded.thumbnails.queue",
        "routing_key": "image.uploaded.#",
        "call_back": generate_thumbnails
    },
    {
        "exchange": "image.events",
        "vhost": "/image_processing",
        "queue": "image.uploaded.watermarks.queue",
        "routing_key": "image.uploaded.#",
        "call_back": apply_watermark
    },
    {
        "exchange": "image.events",
        "vhost": "/image_processing",
        "queue": "image.uploaded.metadata.queue",
        "routing_key": "image.uploaded.#",
        "call_back": extract_metadata
    },
    {
        "exchange": "image.events",
        "vhost": "/image_processing",
        "queue": "image.uploaded.priority.queue",
        "routing_key": "image.uploaded.priority",
        "call_back": apply_operations
    }
    # {
    #     "exchange": "image.dlx",
    #     "vhost": "/image_processing",
    #     "queue": "image.dlq",
    #     "routing_key": "failed.processing",
    # },
    # {
    #     "exchange": "image.delayed",
    #     "vhost": "/image_processing",
    #     "queue": "image.uploaded.thumbnails.queue",
    #     "routing_key": "image.uploaded.retry.thumbnail",
    # }
]

consumers = []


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

    def on_message_callback(self, ch, method, properties, body):
        try:
            decoded_body = body.decode()
            self.callback_func(decoded_body)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
            # todo: add delay message queue and better dead letter queue
            # retry_delay_ms = RETRY_DELAYS[current_retry_count] if current_retry_count < len(RETRY_DELAYS) else \
            # RETRY_DELAYS[-1]
            #
            # new_properties = pika.BasicProperties(
            #     content_type='application/json',
            #     delivery_mode=properties.delivery_mode,  # Preserve persistence
            #     headers={'x-delay': retry_delay_ms}  # Set the delay
            # )
            # self.channel.basic_publish(
            #     exchange=self.delayed_exchange,
            #     routing_key=method.routing_key,  # Use original routing key to go back to original queue
            #     body=body,
            #     properties=new_properties
            # )

    def run(self):
        try:
            self.connection = pika.BlockingConnection(pika.URLParameters(self.amqp_url))
            self.channel = self.connection.channel()

            self.channel.exchange_declare(exchange=self.exchange_name, exchange_type=self.exchange_type, durable=True)
            self.channel.queue_declare(queue=self.queue_name, durable=True)
            self.channel.queue_bind(exchange=self.exchange_name, queue=self.queue_name, routing_key=self.routing_key)

            self.channel.basic_qos(prefetch_count=1)
            self.channel.basic_consume(queue=self.queue_name, on_message_callback=self.on_message_callback, auto_ack=False)

            self.channel.start_consuming()

        except pika.exceptions.AMQPConnectionError as e:
            sys.exit(1)
        except KeyboardInterrupt:
            pass
        except Exception as e:
            sys.exit(1)
        finally:
            if self.connection and not self.connection.is_closed:
                self.connection.close()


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
    import pika

    max_workers = 4
    VIRTUAL_HOST = '/image_processing'
    try:
        futures = []
        with ProcessPoolExecutor(max_workers=max_workers) as executor:
            for binding in bindings:

                amqp_url = f'amqp://{os.getenv("RABBITMQ_USER")}:{os.getenv("RABBITMQ_USER")}@{os.getenv("RABBITMQ_HOST")}:{os.getenv("RABBITMQ_PORT")}'
                future = executor.submit(run_consumer_in_process, (binding, amqp_url))
                futures.append(future)

                for future in futures:
                    if future.done():
                        try:
                            # 'future.result()' would retrieve the return value of the task.
                            # If the task raised an exception, 'future.result()' would re-raise it here.
                            # In this stripped-down code, we simply 'pass' over any exception,
                            # but in production, you'd log or handle this crash.
                            future.result()
                        except Exception as exc:
                            print("couldn't start consumer")

                while True:
                    time.sleep(1)
    except KeyboardInterrupt:
        print("stopping because keyword exception")
    except Exception:
        print("unexpected exception")
    finally:
        sys.exit(0) # Exit the entire Python script with a success status code
