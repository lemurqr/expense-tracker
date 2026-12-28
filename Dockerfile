FROM python:3.11-slim-trixie

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1

COPY requirements.txt .
RUN apt-get update && apt-get -y upgrade && rm -rf /var/lib/apt/lists/* \
    && python -m pip install --no-cache-dir -r requirements.txt \
    && python -m pip uninstall -y pip setuptools wheel \
    && addgroup --system app \
    && adduser --system --ingroup app app \
    && mkdir -p /app/instance \
    && chown app:app /app/instance

# Keep personal exports, backups and local configuration out of image layers.
COPY app.py wsgi.py network_access.py generate_sample_data.py pytest.ini ./
COPY expense_tracker/*.py expense_tracker/schema.sql ./expense_tracker/
COPY expense_tracker/templates/*.html ./expense_tracker/templates/
COPY expense_tracker/static/*.css ./expense_tracker/static/
COPY scripts/*.py ./scripts/
COPY tests/*.py ./tests/
COPY tests/fixtures/*.csv ./tests/fixtures/

USER app

CMD ["gunicorn","--timeout","180","--access-logfile","-","--error-logfile","-","-b","0.0.0.0:8000","wsgi:app"]
