# Pillar 4 — Task 4.1: containerised ETL pipeline (Task 2.2)
#
# Build from the REPO ROOT (needs datasets/ in the build context):
#   docker build -f solutions/submissions/harshitha-gajjala/04_infrastructure/Dockerfile -t presight-etl .
#
# Run (outputs/ mounted so results land on the host):
#   docker run --rm -v "$(pwd)/outputs:/app/outputs" presight-etl
#
# Override paths if needed:
#   docker run --rm -e OUTPUT_DIR=/app/outputs/custom -v "$(pwd)/outputs:/app/outputs" presight-etl

# ---- Builder stage: resolve dependencies into a user site-packages dir ----
FROM python:3.11-slim AS builder
WORKDIR /build
COPY solutions/submissions/harshitha-gajjala/04_infrastructure/requirements-etl.txt .
RUN pip install --no-cache-dir --user -r requirements-etl.txt

# ---- Final stage: slim runtime, only the installed packages + app code ----
FROM python:3.11-slim
WORKDIR /app

COPY --from=builder /root/.local /root/.local
ENV PATH=/root/.local/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    DATA_DIR=/app/datasets \
    OUTPUT_DIR=/app/outputs

COPY solutions/submissions/harshitha-gajjala/04_infrastructure/etl_container.py .
COPY datasets/ ./datasets/

RUN mkdir -p /app/outputs

ENTRYPOINT ["python", "etl_container.py"]
