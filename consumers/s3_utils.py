import uuid
import os
import boto3
from botocore.exceptions import ClientError


s3 = boto3.client(
	"s3",
	endpoint_url=os.getenv("MINIO_ENDPOINT"),
	aws_access_key_id=os.getenv('MINIO_ACCESS_KEY'),
	aws_secret_access_key=os.getenv('MINIO_SECRET_ACCESS_KEY')
)


def init_upload(request):
    key = request.json['filename']
    bucket = os.getenv('MINIO_BUCKET')

    response = s3.create_multipart_upload(
        Bucket=bucket,
        Key=key,
        Metadata={
            'version-id': 'v1',
            'checksum': f'etag-{uuid.uuid4()}'
        }
    )
    return {
        'upload_id': response['UploadId'],
        'key': key
    }


def upload_part(request):
    upload_id = request.form['upload_id']
    part_number = int(request.form['part_number'])
    key = request.form['key']
    file = request.files['file']
    bucket = os.getenv('MINIO_BUCKET')

    response = s3.upload_part(
        Bucket=bucket,
        Key=key,
        PartNumber=part_number,
        UploadId=upload_id,
        Body=file
    )
    return {"part_number": part_number, 'etag': response['ETag']}


def complete_upload(request):
    upload_id = request.json['upload_id']
    key = request.json['key']
    parts = request.json['parts']  # [{'PartNumber': 1, 'ETag': 'etag1'}, ...]

    bucket = os.getenv('MINIO_BUCKET')
    try:

        response = s3.complete_multipart_upload(
            Bucket=bucket,
            Key=key,
            UploadId=upload_id,
            MultipartUpload={'Parts': parts}
        )
    except Exception as e:
        return {"error": str(e)}
    return response


def presigned_url(request):
    bucket = os.getenv('MINIO_BUCKET')
    key = request.json['key']

    try:
        url = s3.generate_presigned_url(
            'get_object',
            Params={'Bucket': bucket, 'Key': key},
            ExpiresIn=30,
        )
    except ClientError as e:
        return {"error": str(e)}

    return {"pre_signed_url": url}


def s3_file(key=None):
    bucket = os.getenv('MINIO_BUCKET')
    response = s3.get_object(Bucket=bucket, Key=key)
    content_type = response['ContentType']
    file_content = response['Body'].read()

    return {"file_content": file_content, "mimetype": content_type}


def upload_file_object(data, key, content_type):
    bucket = os.getenv('MINIO_BUCKET')
    s3.upload_fileobj(data, Bucket=bucket, key=key, ExtraArgs={'ContentType': content_type})
    print(f"uploaded file object to s3 ")

# def load_image(object_key):
#     bucket = os.getenv('MINIO_BUCKET')
#     response = s3.get_object(Bucket=bucket, Key=object_key)
#     file_content = response['Body'].read()
#     return Image.open(io.BytesIO(file_content))
