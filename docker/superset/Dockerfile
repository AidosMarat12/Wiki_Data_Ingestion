FROM apache/superset:latest

USER root
RUN uv  pip install --no-cache-dir "trino[sqlalchemy]"
USER superset