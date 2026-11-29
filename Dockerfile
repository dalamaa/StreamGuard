FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

COPY requirements.txt ./
# The organizers' mirror avoids repeated pypi.org timeouts during Condense builds.
RUN pip install --no-cache-dir --index-url https://pypi.tuna.tsinghua.edu.cn/simple -r requirements.txt \
    && useradd --create-home --uid 10001 streamguard

COPY config.py engine.py main.py ./

USER streamguard

ENTRYPOINT ["python", "-u", "main.py"]
