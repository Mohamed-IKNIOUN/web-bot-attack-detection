FROM apache/spark:3.5.3

USER root

# Ensure Ivy cache directory exists and is writable by spark user
RUN mkdir -p /tmp/.ivy2 && chmod -R 777 /tmp/.ivy2

COPY requirements.txt /tmp/requirements-spark.txt
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt && rm -f /tmp/requirements-spark.txt

COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark
ENV HOME=/tmp
ENV SPARK_IVY_DIR=/tmp/.ivy2
