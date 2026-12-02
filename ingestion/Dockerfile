# Imagem do Cloud Run Job. Construir a partir da raiz do repositório (scripts/deploy.sh build):
#   docker build -f ingestion/Dockerfile -t <imagem> .
# O contexto é a raiz porque o gold lê transformations/gold/ em tempo de execução.
# Sem credenciais na imagem: no Cloud Run, a conta de serviço é a anexada ao job.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingestion/ ingestion/
COPY transformations/gold/ transformations/gold/

RUN useradd --no-create-home --uid 10001 pipeline
USER pipeline

# Sem argumentos, processa o mês M-2. Para outros: --start=AAAA-MM --end=AAAA-MM
ENTRYPOINT ["python", "-m", "ingestion.main"]
