import io
import os
import boto3
from PIL import Image, ImageDraw, ImageFont, ExifTags
from s3_utils import s3_file, upload_file_object


s3 = boto3.client(
	"s3",
	endpoint_url=os.getenv("MINIO_ENDPOINT"),
	aws_access_key_id=os.getenv('MINIO_ACCESS_KEY'),
	aws_secret_access_key=os.getenv('MINIO_SECRET_ACCESS_KEY')
)

SIZES = [(64, 64), (128, 128)]
# Set default watermark text
DEFAULT_WATERMARK_TEXT = "© watermark"


# === THUMBNAIL GENERATION ===
def generate_thumbnails(file_key):
    image = Image.open(io.BytesIO(s3_file(file_key)))
    thumbnails_data = {}
    for size in SIZES:
        thumb = image.copy()
        thumb.thumbnail(size)
        buffer = io.BytesIO()
        thumb.save(buffer, format="JPEG")
        thumbnails_data[f"thumb_{size[0]}x{size[1]}"] = buffer.getvalue()
    for size_key, thumb_bytes in thumbnails_data.items():
        thumbnail_key = f"thumbnails/{file_key}_{size_key}.jpeg"
        upload_file_object(thumb_bytes, thumbnail_key, content_type='image/jpeg')


# === WATERMARKING ===
def apply_watermark(file_key, text=DEFAULT_WATERMARK_TEXT):
    image = Image.open(io.BytesIO(s3_file(file_key)))
    watermarked = image.copy().convert("RGBA")
    txt_layer = Image.new("RGBA", watermarked.size, (255, 255, 255, 0))
    draw = ImageDraw.Draw(txt_layer)

    font_size = max(20, watermarked.size[0] // 20)
    try:
        font = ImageFont.truetype("arial.ttf", font_size)
    except IOError:
        font = ImageFont.load_default()

    text_width, text_height = draw.textsize(text, font)
    position = (watermarked.size[0] - text_width - 10, watermarked.size[1] - text_height - 10)

    draw.text(position, text, fill=(255, 255, 255, 128), font=font)
    combined = Image.alpha_composite(watermarked, txt_layer).convert("RGB")

    buffer = io.BytesIO()
    combined.save(buffer, format="JPEG")
    watermark_key = f"watermark/{file_key}.jpeg"
    upload_file_object( combined, watermark_key, content_type='image/jpeg')


# === METADATA EXTRACTION ===
def extract_metadata(file_key):
    image = Image.open(io.BytesIO(s3_file(file_key)))
    metadata = {}
    try:
        exif = image._getexif()
        if exif:
            for tag, value in exif.items():
                tag_name = ExifTags.TAGS.get(tag, tag)
                metadata[tag_name] = value
    except Exception:
        pass

    metadata.update({
        "format": image.format,
        "mode": image.mode,
        "size": image.size,
    })
    return metadata


def apply_operations(file_key):
    generate_thumbnails(file_key)
    extract_metadata(file_key)
    apply_watermark(file_key)

# === LOAD IMAGE FROM BYTES ===
def load_image(bucket_name, object_key):
    response = s3.get_object(Bucket=bucket_name, Key=object_key)
    file_content = response['Body'].read()
    return Image.open(io.BytesIO(file_content))
