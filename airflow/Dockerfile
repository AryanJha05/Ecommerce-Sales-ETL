FROM apache/airflow:3.1.5-python3.12
COPY --chown=airflow:root requirements.txt /tmp/ecommerce-requirements.txt
RUN pip install --no-cache-dir -r /tmp/ecommerce-requirements.txt
