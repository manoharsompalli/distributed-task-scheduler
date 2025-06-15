import json
from flask import Flask, request, jsonify, Response
from pika import BasicProperties
from s3_utils import init_multipart_upload, upload_multipart, complete_multipart
from producer import producer
from db import write_to_users, read_users, write_to_followers, read_followers_followee_id, read_followers_follower_id, \
    write_to_user_story_schedule, read_user_story_schedule, write_user_files

app = Flask(__name__)


@app.route('/users', methods=['POST'])
def create_user():
    data = request.json
    name = data.get("name")
    if not name:
        return {"error": "name is required"}, 400
    write_to_users(name)
    return {"message": "user created"}, 201


@app.route('/users/<uuid:user_id>', methods=['GET'])
def get_user(user_id):
    row = read_users(str(user_id))
    return jsonify(dict(row)) if row else ("User not found", 404)


@app.route('/<uuid:user_id>/follow/<uuid:follower_id>', methods=['POST'])
def follow(user_id, follower_id):
    write_to_followers(str(follower_id), str(user_id))
    return {"message": f"{follower_id} is now following {user_id}"}, 201


@app.route('/<uuid:user_id>/followers', methods=['GET'])
def get_followers(user_id):
    rows = read_followers_followee_id(str(user_id))
    return jsonify([dict(row) for row in rows])


@app.route('/<uuid:user_id>/following', methods=['GET'])
def get_following(user_id):
    rows = read_followers_follower_id(str(user_id))
    return jsonify([dict(row) for row in rows])


@app.route('/<uuid:user_id>/story_schedule', methods=['POST'])
def schedule_story(user_id):
    data = request.json
    story_name = data.get("story_name")
    image_id = data.get("image_id")
    schedule_time = data.get("schedule_time")  # ISO8601

    if not all([story_name, image_id, schedule_time]):
        return {"error": "story_name, image_id, and schedule_time are required"}, 400

    write_to_user_story_schedule(str(user_id), story_name, schedule_time, image_id)
    return {"message": "story scheduled"}, 201


@app.route('/<uuid:user_id>/story_schedule', methods=['GET'])
def get_story_schedule(user_id):
    rows = read_user_story_schedule(str(user_id))
    return jsonify([dict(row) for row in rows]) if rows else ("No schedule found", 404)


# @app.route('/<uuid:user_id>/stories', methods=['POST'])
# def create_story(user_id):
#     from datetime import datetime
#     data = request.json
#     story_name = data.get("story_name")
#     image_id = data.get("image_id")
#     auto_delete_time = data.get("auto_delete_time")
#
#     if not all([story_name, image_id, auto_delete_time]):
#         return {"error": "story_name, image_id, and auto_delete_time are required"}, 400
#
#     try:
#         dt = datetime.fromisoformat(auto_delete_time)
#     except ValueError:
#         return {"error": "Invalid auto_delete_time format. Use ISO8601."}, 400
#
#     execute(
#         """INSERT INTO public.user_stories (user_id, story_name, image_id, auto_delete_time)
#            VALUES (%s, %s, %s, %s);""",
#         (str(user_id), story_name, image_id, dt)
#     )
#     return {"message": "Story created successfully"}, 201


# @app.route('/<uuid:user_id>/stories', methods=['GET'])
# def get_all_stories(user_id):
#     rows = fetchall("SELECT * FROM public.user_stories WHERE user_id = %s;", (str(user_id),))
#     return jsonify([dict(row) for row in rows])
#
#
# @app.route('/<uuid:user_id>/stories/<uuid:story_id>', methods=['GET'])
# def get_story(user_id, story_id):
#     row = fetchone(
#         "SELECT * FROM public.user_stories WHERE user_id = %s AND story_id = %s;",
#         (str(user_id), str(story_id))
#     )
#     return jsonify(dict(row)) if row else ("Story not found", 404)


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

    response = complete_multipart(request)
    if not response:
        return jsonify({}), 500
    message_body = json.dumps({"image_key": response["Key"], "action": "uploaded"})
    producer.basic_publish(exchange='image.events', routing_key='image.uploaded.thumbnails', body=message_body,
                           properties=BasicProperties(content_type='application/json', delivery_mode=2))
    write_user_files(
        user_id=response.get("user_id"),
        file_name=response.get("file_name"),
        mime_type=response.get("mime_type"),
        s3_bucket=response.get("bucket"),
        s3_key=response.get("Key")
    )
    return jsonify(response)


@app.route('/')
def hello():
    return "Hello World!"


if __name__ == '__main__':
    producer.connect()
    app.run(host='0.0.0.0', port=8000)
