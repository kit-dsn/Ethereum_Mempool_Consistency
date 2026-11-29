FROM python:3.12-slim
WORKDIR /app
COPY crawler-discv4/requirements.txt ./crawler-discv4/requirements.txt
RUN pip install --no-cache-dir -r crawler-discv4/requirements.txt
COPY common/ ./common/
COPY crawler-discv4/ ./crawler-discv4/
ENV PYTHONPATH=/app
CMD ["python", "-u", "crawler-discv4/crawler.py"]
