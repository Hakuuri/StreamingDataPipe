from __future__ import annotations

import base64
import io
import os
from typing import Iterable

from PIL import Image
import pytesseract
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, udf
from pyspark.sql.types import StringType, StructField, StructType


_SPARK_SESSION: SparkSession | None = None


def spark_session():
    global _SPARK_SESSION

    if _SPARK_SESSION is not None:
        return _SPARK_SESSION

    spark_master_url = os.getenv("SPARK_MASTER_URL")
    spark_master_host = os.getenv("SPARK_MASTER_HOST")
    master = spark_master_url or (f"spark://{spark_master_host}:7077" if spark_master_host else "local[*]")
    driver_host = os.getenv("DRIVER_HOST", "host.docker.internal")

    builder = SparkSession.builder.appName("pyspark_tesseract_ocr").master(master)

    # Driver networking settings are required only with a remote Spark master.
    if master.startswith("spark://"):
        builder = (builder
            .config("spark.driver.host", driver_host)
            .config("spark.driver.port", "5001")
            .config("spark.driver.bindAddress", "0.0.0.0")
            .config("spark.driver.blockManager.port", "5002")
        )

    _SPARK_SESSION = builder.getOrCreate()
    return _SPARK_SESSION


def run_ocr_job(image_inputs: Iterable[str]) -> DataFrame:
    spark = spark_session()
    def perform_ocr(image_input: str) -> str:
        if image_input is None:
            return ""

        try:
            image_bytes = base64.b64decode(image_input, validate=True)
            image = Image.open(io.BytesIO(image_bytes))
        except Exception:
            try:
                image = Image.open(image_input)
            except Exception:
                return ""

        try:
            if image.mode != "RGB":
                image = image.convert("RGB")
            return pytesseract.image_to_string(image).strip()
        except Exception:
            return ""

    ocr_udf = udf(perform_ocr, StringType())

    input_schema = StructType([StructField("image_path", StringType(), nullable=False)])
    input_rows = [(value,) for value in image_inputs]
    images_df = spark.createDataFrame(input_rows, schema=input_schema)

    return images_df.withColumn("ocr_text", ocr_udf(col("image_path")))


def tesseract_with_spark( image_inputs: Iterable[str]) -> DataFrame:
    return run_ocr_job(image_inputs)


if __name__ == "__main__":
    spark_session = SparkSession.builder.appName("pyspark-tesseract-ocr").getOrCreate()

    sample_inputs = [
        "./data/image1.png",
        "./data/image2.jpg",
    ]

    result_df = tesseract_with_spark(sample_inputs)
    result_df.show(truncate=False)

    spark_session.stop()
