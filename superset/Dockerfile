FROM apache/superset:4.0.2

USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.9
COPY superset/superset_config.py /app/pythonpath/superset_config.py
COPY superset/entrypoint.sh superset/bootstrap_dashboard.py /app/eventguard/
RUN chmod 755 /app/eventguard/entrypoint.sh
USER superset

CMD ["/app/eventguard/entrypoint.sh"]
