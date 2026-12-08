FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir confluent-kafka==2.11.1 boto3==1.40.21 pyarrow==21.0.0
COPY sink.py .
CMD ["python", "-u", "sink.py"]
