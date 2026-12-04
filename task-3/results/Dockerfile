FROM python:3.12-slim

WORKDIR /app
COPY app/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/export_table.py .

# Запуск не от root
RUN useradd --uid 10001 --create-home exporter
USER 10001

ENTRYPOINT ["python", "/app/export_table.py"]
