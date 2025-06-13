import json
from flask import Flask, request, jsonify, Response
from pika import BasicProperties
from s3_utils import init_multipart_upload, upload_multipart, complete_multipart
from producer import conn

app = Flask(__name__)


@app.route('/upload/init', methods=['POST'])
def init_upload():
    resp = init_multipart_upload(request)
    return jsonify(resp)


@app.route('/upload/part', methods=['POST'])
def upload_part():

    response = upload_multipart(request)
    return jsonify(response)


@app.route('/upload/complete', methods=['POST'])
def complete_upload():

    response = complete_multipart(request) # image.events
    message_body = json.dumps({"image_key": response["key"], "action": "uploaded"})
    conn.basic_publish(exchange='image.events', routing_key='image.uploaded.#',
                       body=message_body,
                       properties=BasicProperties(content_type='application/json', delivery_mode=2))
    return jsonify(response)


@app.route('/')
def hello():
    return "Hello World!"



if __name__ == '__main__':
    app.run(host='0.0.0.0', port=8000)
