FROM apache/spark:4.0.1-scala2.13-java21-python3-ubuntu
 
# Install system deps (tesseract) and python tools
USER root
 
RUN apt update && apt install -y tesseract-ocr tesseract-ocr-fra
 
RUN pip install pytesseract
 
 