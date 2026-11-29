FROM python:3.12-slim
WORKDIR /app
COPY geoip/requirements.txt ./geoip/requirements.txt
RUN pip install --no-cache-dir -r geoip/requirements.txt
COPY common/ ./common/
COPY geoip/ ./geoip/
ENV PYTHONPATH=/app
CMD ["python", "-u", "geoip/enrich.py"]
