FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY etl.py schema.sql ./
COPY examples ./examples
USER 10001:10001
ENTRYPOINT ["python", "etl.py"]
