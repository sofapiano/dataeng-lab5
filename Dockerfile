FROM python:3.14-slim

# PYTHONUNBUFFERED — иначе kubectl logs будет пустым до самого конца,
# а при OOMKilled мы не увидим вообще ничего.
# PYTHONUTF8 — в данных кириллица, в slim-образе локаль POSIX.
ENV PYTHONUNBUFFERED=1 \
    PYTHONUTF8=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY reference/ ./reference/

ENTRYPOINT ["python"]