import base64
import os
from io import BytesIO

from PIL import Image, ImageDraw
import pytest
from pyspark.sql import SparkSession

from app.pyspark_ocr import tesseract_with_spark

def _create_base64_png(color: str, text: str = "TEST OCR") -> str:
    image = Image.new("RGB", (220, 80), color=color)
    draw = ImageDraw.Draw(image)
    text_color = "white" if color.lower() in {"black", "blue", "navy", "purple"} else "black"
    draw.text((10, 30), text, fill=text_color)
    buffer = BytesIO()
    image.save(buffer, format="PNG")
    return base64.b64encode(buffer.getvalue()).decode("utf-8")


def _decode_base64_images_to_files(encoded_images: list[str], tmp_path) -> list[str]:
    paths: list[str] = []
    for index, encoded in enumerate(encoded_images):
        image_bytes = base64.b64decode(encoded)
        image_path = tmp_path / f"img_{index}.png"
        image_path.write_bytes(image_bytes)
        paths.append(str(image_path))
    return paths


def test_tesseract_with_spark_from_base64_images(tmp_path):
    samples = [
        ("white", "TEST OCR WHITE"),
        ("black", "TEST OCR BLACK"),
        ("blue", "TEST OCR BLUE"),
    ]

    encoded_images = [
        _create_base64_png(color, text)
        for color, text in samples
    ]

    _decode_base64_images_to_files(encoded_images, tmp_path)

    result_df = tesseract_with_spark(encoded_images)
    rows = result_df.collect()

    assert len(rows) == len(encoded_images)
    assert set(result_df.columns) == {"image_path", "ocr_text"}

    returned_paths = {row["image_path"] for row in rows}
    assert returned_paths == set(encoded_images)

    for row in rows:
        assert isinstance(row["ocr_text"], str)

    normalized_ocr_texts = ["".join(row["ocr_text"].upper().split()) for row in rows]
    assert any("TEST" in text and "OCR" in text for text in normalized_ocr_texts)
