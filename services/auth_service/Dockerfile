FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY main.py auth.py database.py generate_keys.py ./
ENV JWT_PRIVATE_KEY_FILE=/app/keys/private.pem

EXPOSE 8002
CMD ["python", "-m", "uvicorn", "main:create_app", "--factory", "--host", "0.0.0.0", "--port", "8002"]
