import json
from producer import producer
from pika import BasicProperties


def execute():
    message_body = json.dumps({"image_key": "key", "action": "uploaded"})
    print(f"producerproducerproducer {producer}")
    producer.basic_publish(exchange='image.events', routing_key='image.uploaded.thumbnails', body=message_body,
                           properties=BasicProperties(content_type='application/json', delivery_mode=2))

if __name__ == '__main__':
    execute()
