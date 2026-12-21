FROM spark:4.1.2-scala2.13-java17-python3-ubuntu

USER root
RUN python3 -m pip install --no-cache-dir --target /opt/spark/python-app-deps \
      'psycopg[binary]>=3.2,<4' 'python-dotenv>=1,<2' \
    && mkdir -p /opt/spark/state \
    && chown spark:spark /opt/spark/state
USER spark
