FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    STORE_ROOT=/data/store

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts

# 启动前生成两版样例（已存在则跳过）；uvicorn 启动时由 lifespan 执行卷迁移核验
CMD ["sh", "-c", "python scripts/generate_sample.py --root \"$STORE_ROOT\" && uvicorn app.main:app --host 0.0.0.0 --port 8000"]
