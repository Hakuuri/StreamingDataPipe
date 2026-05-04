# Use the uv Docker image with Python 3.12
FROM ghcr.io/astral-sh/uv:python3.12-trixie
 
RUN apt update && apt install -y --no-install-recommends \
	python3-watchdog \
	tesseract-ocr \
	libtesseract-dev \
	openjdk-21-jdk \
	&& rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"
 
# Copy the pyproject.toml and uv.lock files first to leverage Docker cache
COPY pyproject.toml uv.lock /

# Install dependencies using uv sync
RUN uv sync --frozen
 
# Copy the rest of the application code
COPY ./app /app
 
# Copy the vscode launch configuration
COPY ./.vscode /.vscode
 
COPY start.sh /
 
RUN chmod +x /start.sh
 
CMD ["/bin/bash", "/start.sh"]