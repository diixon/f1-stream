FROM python:3.10-slim
WORKDIR /app
COPY pyproject.toml requirements.txt ./
COPY src ./src
COPY config ./config
COPY data ./data
COPY scripts ./scripts
RUN pip install --no-cache-dir -e .
CMD ["python3", "-m", "f1stream.cli", "run", "--mode", "replay", "--speed", "400"]
