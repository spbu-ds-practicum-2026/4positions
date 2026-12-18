"""Самостоятельный API Gateway TimeBook. Запуск: python main.py."""
import os
from math import ceil
from time import monotonic
from contextlib import asynccontextmanager, AsyncExitStack
from itertools import cycle
from pathlib import Path
from typing import Annotated

import httpx
import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, HTTPException, Path as ApiPath, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

if __package__:
    from .models import Credentials, TokenResponse, CreateBooking, verify_token, safe_validation_error
else:
    from models import Credentials, TokenResponse, CreateBooking, verify_token, safe_validation_error

ROOT = Path(__file__).resolve().parent
PositiveID = Annotated[int, ApiPath(gt=0, le=2**63 - 1)]

def create_app(public_key=None, auth_url=None, timebook_urls=None, transport=None, auth_transport=None):
    load_dotenv(ROOT / '.env')
    if public_key is None:
        path = ROOT / os.getenv('JWT_PUBLIC_KEY_FILE', '../auth_service/keys/public.pem')
        public_key = serialization.load_pem_public_key(path.read_bytes())
    if not isinstance(public_key, rsa.RSAPublicKey) or public_key.key_size < 2048:
        raise ValueError('Нужен публичный RSA-ключ размером не менее 2048 бит.')
    auth_url = auth_url if auth_url is not None else os.getenv('AUTH_URL','http://127.0.0.1:8002')
    urls = list(timebook_urls) if timebook_urls is not None else os.getenv('TIMEBOOK_URLS','http://127.0.0.1:8001').split(',')
    urls = [url.strip().rstrip('/') for url in urls if url.strip()]
    if not urls: raise ValueError('Укажите хотя бы один адрес TIMEBOOK_URLS.')
    for address in [auth_url, *urls]:
        url = httpx.URL(address)
        if url.scheme not in ('http','https') or not url.host or url.path not in ('','/') or url.query or url.fragment or url.username or url.password:
            raise ValueError('Адрес сервиса должен иметь вид http://host:port.')
    # Тайм-ауты по этапам HTTP, не общий дедлайн операции.
    @asynccontextmanager
    async def lifespan(app):
        async with AsyncExitStack() as stack:
            app.state.auth = await stack.enter_async_context(httpx.AsyncClient(
                base_url=auth_url, timeout=10, transport=auth_transport, trust_env=False, follow_redirects=False))
            clients = [await stack.enter_async_context(httpx.AsyncClient(
                base_url=url, timeout=httpx.Timeout(10, connect=2), transport=transport, trust_env=False, follow_redirects=False)) for url in urls]
            app.state.nodes = cycle(clients)
            app.state.node_count = len(clients)
            app.state.clients = clients
            yield

    app = FastAPI(title='TimeBook API Gateway', lifespan=lifespan)
    limit = int(os.getenv('RATE_LIMIT_PER_MINUTE', '120'))
    if limit < 1:
        raise ValueError('RATE_LIMIT_PER_MINUTE должен быть положительным.')
    counts = {}
    window_end = monotonic() + 60

    @app.middleware('http')
    async def limit_requests(request: Request, call_next):
        nonlocal window_end
        now = monotonic()
        if now >= window_end:
            counts.clear()
            window_end = now + 60
        peer = request.client.host if request.client else None
        count = counts.get(peer, 0)
        if count >= limit:
            return JSONResponse(status_code=429, content={'detail': 'rate_limit_exceeded'},
                                headers={'Retry-After': str(ceil(window_end - now)), 'Cache-Control': 'no-store'})
        counts[peer] = count + 1
        return await call_next(request)

    app.add_exception_handler(RequestValidationError, safe_validation_error)
    bearer = HTTPBearer(auto_error=False)

    def current_user(credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]) -> int:
        if credentials is None:
            raise HTTPException(401, detail='missing_token', headers={'WWW-Authenticate':'Bearer'})
        try:
            return verify_token(credentials.credentials, public_key)
        except jwt.InvalidTokenError:
            raise HTTPException(401, detail='invalid_token', headers={'WWW-Authenticate':'Bearer'}) from None

    UserID = Annotated[int, Depends(current_user)]

    async def forward(request, path, *, method='GET', body=None, params=None, user_id=None, auth=False):
        headers = {'Accept':'application/json'}
        if user_id is not None:
            headers['X-User-ID'] = str(user_id)
        # Read requests may use another instance if the initial connection failed.
        # Booking retries remain the client's responsibility with the same request_id.
        attempts = 1 if auth or method != 'GET' else request.app.state.node_count
        # Choose the initial instance round-robin, then try distinct alternatives.
        clients = [request.app.state.auth] if auth else [next(request.app.state.nodes)]
        if attempts > 1:
            # Snapshot the additional clients without advancing the shared round-robin cursor.
            nodes = request.app.state.clients
            first = nodes.index(clients[0])
            clients.extend(nodes[(first+i) % len(nodes)] for i in range(1, attempts))
        for index, client in enumerate(clients):
            try:
                upstream = await client.request(method, path, json=body, params=params, headers=headers)
                break
            except httpx.RequestError as exc:
                if isinstance(exc, (httpx.NetworkError, httpx.RemoteProtocolError, httpx.ConnectTimeout)) and index + 1 < attempts:
                    continue
                if auth:
                    data = {'detail':'auth_service_unavailable'}
                else:
                    data = {'code':'timebook_unavailable'}
                    if method != 'GET':
                        data.update(result='unknown', retry_with_same_request_id=True)
                return JSONResponse(status_code=503, content=data, headers={'Cache-Control':'no-store'})
        response_headers = {name: upstream.headers[name] for name in ('content-type','retry-after','www-authenticate') if name in upstream.headers}
        response_headers['Cache-Control'] = 'no-store'
        return Response(content=upstream.content, status_code=upstream.status_code, headers=response_headers)

    @app.get('/health')
    async def health():
        return {'status':'ok','service':'api-gateway'}

    @app.post('/auth/register', status_code=201, response_model=TokenResponse, include_in_schema=False)
    @app.post('/api/auth/register', status_code=201, response_model=TokenResponse)
    async def register(request: Request, body: Credentials):
        return await forward(request, '/auth/register', method='POST', auth=True,
                             body={'login':body.login,'password':body.password.get_secret_value()})

    @app.post('/auth/login', response_model=TokenResponse, include_in_schema=False)
    @app.post('/api/auth/login', response_model=TokenResponse)
    async def login(request: Request, body: Credentials):
        return await forward(request, '/auth/login', method='POST', auth=True,
                             body={'login':body.login,'password':body.password.get_secret_value()})

    @app.get('/resources', include_in_schema=False)
    @app.get('/api/resources')
    async def resources(request: Request, user_id: UserID):
        return await forward(request, '/resources', user_id=user_id)

    @app.get('/api/resources/{resource_id}/schedule')
    async def schedule(request: Request, resource_id: PositiveID, user_id: UserID):
        return await forward(request, f'/resources/{resource_id}/schedule', user_id=user_id)

    @app.post('/booking', status_code=201, include_in_schema=False)
    @app.post('/api/bookings', status_code=201)
    async def book(request: Request, body: CreateBooking, user_id: UserID):
        # usr_id comes exclusively from a verified JWT, never from client JSON.
        return await forward(request, '/booking', method='POST', user_id=user_id,
                             body={'res_id': body.resource_id, 'slot_id': body.slot_id, 'usr_id': user_id,
                                   'request_id': body.request_id})

    return app

if __name__ == '__main__':
    import uvicorn
    try:
        app = create_app()
    except (OSError, ValueError) as exc:
        raise SystemExit('Не удалось настроить Gateway. Проверь публичный ключ Auth Service и адреса в .env.') from None
    uvicorn.run(app, host='127.0.0.1', port=8000)
