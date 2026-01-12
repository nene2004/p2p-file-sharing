FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY peer.py index.html /app/

CMD ["python3", "peer.py", "peer1", "0.0.0.0", "6100", "8100", "."]
