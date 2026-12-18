FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY main.py ./
ENV GATEWAY_URL=http://api_gateway:8000

CMD ["python", "main.py"]
