FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py database.py hashing.py migrate.py ./

ENV TIMEBOOK_HOST=0.0.0.0
ENV TIMEBOOK_PORT=8001
ENV TIMEBOOK_CONFIG_FILE=/app/config.json

EXPOSE 8001

CMD ["python", "main.py"]