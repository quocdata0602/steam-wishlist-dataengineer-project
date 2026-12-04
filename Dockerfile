FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY sql/ ./sql/
COPY tests/ ./tests/
COPY data/wishlist.csv ./data/wishlist.csv
COPY pyproject.toml .

CMD ["python", "-m", "src.pipeline"]
