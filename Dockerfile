FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt \
    && useradd --create-home --uid 10001 streamguard

COPY config.py engine.py main.py ./

USER streamguard

ENTRYPOINT ["python", "-u", "main.py"]
