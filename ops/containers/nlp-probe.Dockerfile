FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 TOKENIZERS_PARALLELISM=false \
    OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1 \
    NUMEXPR_NUM_THREADS=1 MOOBY_EMBEDDING_MODEL_DIR=/models/embedding
COPY requirements.txt /app/requirements.txt
RUN python -m pip install --no-cache-dir torch==2.15.0 --index-url https://download.pytorch.org/whl/cpu \
    && python -m pip install --no-cache-dir -r /app/requirements.txt
COPY src /app/src
COPY evaluation /app/evaluation
COPY probe_nlp_container.py /app/scripts/probe_nlp_container.py
USER 65534:65534
ENTRYPOINT ["python", "-B", "/app/scripts/probe_nlp_container.py"]
