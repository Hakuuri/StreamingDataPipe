FROM ghcr.io/astral-sh/uv:python3.12-bookworm

WORKDIR /app

# Copy project files
COPY pyproject.toml uv.lock ./

# Sync dependencies
RUN uv sync --frozen

# Copy application code
COPY . .

# Copy the vscode launch configuration
COPY ./.vscode /.vscode

# Expose port
EXPOSE 8000
EXPOSE 8001


RUN chmod +x ./start.sh

CMD ["/bin/bash", "./start.sh"]
