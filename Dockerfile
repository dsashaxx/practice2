FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir 'pyiceberg[pyarrow,sql-sqlite]==0.9.1' 'kafka-python==2.2.8' 'boto3==1.38.46'
COPY consumer.py .
CMD ["python", "-u", "consumer.py"]
