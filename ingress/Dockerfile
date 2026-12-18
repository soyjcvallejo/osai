FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# main.py   → el ingress (uvicorn main:app): valida la firma, deduplica y ENCOLA.
# worker.py → el consumidor de la cola duradera (python worker.py): corre el turno.
# Los dos servicios comparten esta imagen y solo cambian el `command` en el compose.
COPY main.py .
COPY worker.py .
COPY agrupacion.py .
COPY logutil.py .
COPY config.py .

RUN useradd --uid 10001 --create-home app
USER app

EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
