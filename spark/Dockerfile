FROM apache/spark:3.5.0

USER root
WORKDIR /app

COPY . .

RUN pip install --no-cache-dir -r requirements.txt

CMD ["/opt/spark/bin/spark-submit", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", "streaming_job.py"]