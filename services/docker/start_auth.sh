#!/bin/sh
set -eu
if [ ! -f keys/private.pem ]; then
    python generate_keys.py
fi
# Derive the public key every time from the persistent private key.
python - <<'PYKEY'
from pathlib import Path
from cryptography.hazmat.primitives import serialization
key = serialization.load_pem_private_key(Path("keys/private.pem").read_bytes(), password=None)
data = key.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
Path("/public/public.pem.tmp").write_bytes(data)
Path("/public/public.pem.tmp").replace("/public/public.pem")
PYKEY
exec python -m uvicorn main:create_app --factory --host 0.0.0.0 --port 8002
