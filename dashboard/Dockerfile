FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY data.py app.py ./

ENV PYTHONUNBUFFERED=1 \
    PORT=8080 \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false

RUN useradd --create-home appuser && mkdir -p /data && chown appuser /data
USER appuser

EXPOSE 8080
# Shell form so Cloud Run's $PORT is expanded.
CMD streamlit run app.py --server.port=$PORT --server.address=0.0.0.0 --server.headless=true
