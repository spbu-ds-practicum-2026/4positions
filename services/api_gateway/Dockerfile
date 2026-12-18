FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY main.py models.py ./
ENV AUTH_URL=http://auth_service:8002 TIMEBOOK_URLS=http://timebook:8001 JWT_PUBLIC_KEY_FILE=/app/keys/public.pem

EXPOSE 8000
CMD ["python", "-m", "uvicorn", "main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
