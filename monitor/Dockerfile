FROM python:3.12-slim
RUN pip install --no-cache-dir "psycopg[binary]==3.2.9"
COPY exporter.py /app/exporter.py
USER 65534
CMD ["python", "/app/exporter.py"]
