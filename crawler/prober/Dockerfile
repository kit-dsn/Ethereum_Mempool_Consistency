FROM python:3.12-slim
WORKDIR /app
COPY prober/requirements.txt ./prober/requirements.txt
RUN pip install --no-cache-dir -r prober/requirements.txt
COPY common/ ./common/
COPY crawler-discv4/discv4_protocol.py ./discv4_protocol.py
COPY prober/probe.py .
COPY prober/rlpx.py .
ENV PYTHONPATH=/app
CMD ["python", "-u", "probe.py"]
