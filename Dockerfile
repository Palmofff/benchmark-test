FROM python:3.13-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

COPY . /app
RUN pip install --no-cache-dir --upgrade pip && pip install --no-cache-dir \
    fastapi>=0.136.1 \
    uvicorn>=0.46.0 \
    apscheduler>=3.10.4 \
    asyncpg>=0.30.0 \
    minio>=7.2.18 \
    motor>=3.7.1 \
    pydantic-settings>=2.11.0 \
    sqlalchemy[asyncio]>=2.0.44

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
