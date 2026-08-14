FROM python:3.11-slim-trixie

WORKDIR /app

COPY requirements.txt .
RUN python -m pip install --no-cache-dir -r requirements.txt \
    && python -m pip uninstall -y pip setuptools wheel \
    && addgroup --system app \
    && adduser --system --ingroup app app \
    && mkdir -p /app/instance \
    && chown -R app:app /app

COPY --chown=app:app . .

USER app

CMD ["gunicorn","--timeout","180","--access-logfile","-","--error-logfile","-","-b","0.0.0.0:8000","wsgi:app"]
