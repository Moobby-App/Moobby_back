# Build only from the allowlisted context produced by prepare_nlp_worker.py.
FROM python:3.12-slim@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 TOKENIZERS_PARALLELISM=false \
    OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 \
    NUMEXPR_NUM_THREADS=1 MOOBY_EMBEDDING_MODEL_DIR=/models/embedding
COPY requirements.txt /app/requirements.txt
RUN python -m pip install --no-cache-dir torch==2.15.0 --index-url https://download.pytorch.org/whl/cpu \
    && python -m pip install --no-cache-dir -r /app/requirements.txt
RUN python -m pip install --no-cache-dir 'psycopg[binary]==3.3.8' \
    && mkdir -p /app/.local/worker \
    && chown -R 65534:65534 /app/.local
COPY src /app/src
COPY evaluation /app/evaluation
COPY embedding /models/embedding
COPY scripts /app/scripts
USER 65534:65534
ENTRYPOINT ["python", "-B", "/app/scripts/nlp_entrypoint.py"]
CMD ["--mode", "preflight"]
