# Airflow plus the Spark client. Java and Spark are copied from the Spark image,
# so the driver and the executors run exactly the same files.
FROM apache/airflow:slim-3.4.1-python3.12

COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PATH="${PATH}:/opt/java/openjdk/bin:/opt/spark/bin"

COPY docker/airflow/requirements.txt docker/airflow/requirements-test.txt /requirements/
RUN pip install --no-cache-dir -r /requirements/requirements.txt -r /requirements/requirements-test.txt

# Airflow opens this file for writing at startup, so the airflow user must own it.
COPY --chown=airflow:root docker/airflow/passwords.json /opt/airflow/passwords.json

ENV PYTHONPATH=/opt/airflow/src
COPY pyproject.toml /opt/airflow/
COPY src /opt/airflow/src
COPY dags /opt/airflow/dags
# tests/fixtures is also the sample that the pipeline ingests.
COPY tests /opt/airflow/tests
