FROM apache/spark:3.5.4-python3

ENV HOME=/home/spark


USER root

RUN pip install --no-cache-dir psycopg[binary] python-dotenv \
    && mkdir -p /home/spark/.ivy2 \
    && chown -R 185:185 /home/spark

ENV PYTHONPATH=/app/src:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

WORKDIR /app

USER 185