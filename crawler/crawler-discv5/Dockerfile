FROM python:3.12-slim
WORKDIR /app
COPY crawler-discv5/requirements.txt ./crawler-discv5/requirements.txt
RUN pip install --no-cache-dir -r crawler-discv5/requirements.txt
COPY common/ ./common/
COPY crawler-discv5/ ./crawler-discv5/
ENV PYTHONPATH=/app
CMD ["python", "-u", "crawler-discv5/crawler.py"]
