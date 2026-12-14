
FROM apache/airflow:2.10.0


USER root


RUN curl -LsSf https://astral.sh/uv/install.sh | sh && \
    mv /root/.local/bin/uv /usr/local/bin/uv


USER airflow


COPY requirements.txt /requirements.txt


RUN uv pip install --no-cache -r /requirements.txt