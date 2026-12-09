import asyncio
import logging
import os
from urllib.parse import urlsplit, urlunsplit
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import PyMongoError
from redis.asyncio import Redis
from redis.exceptions import RedisError

from cache_keys import users_cache_key

STATISTICS_TIMEOUT = 10
logger = logging.getLogger(__name__)

HOP_HEADERS = {b'connection', b'keep-alive', b'proxy-authenticate', b'proxy-authorization', b'te', b'trailer', b'transfer-encoding', b'upgrade'}


def headers_for_forwarding(headers, decoded=False):
    excluded = set(HOP_HEADERS)
    for key, value in headers:
        if key.lower() == b'connection':
            excluded.update(x.strip().lower() for x in value.split(b','))
    if decoded:
        excluded.update({b'content-encoding', b'content-length'})
    else:
        excluded.add(b'host')
    return [(k.lower(), v) for k, v in headers if k.lower() not in excluded]


@asynccontextmanager
async def lifespan(app):
    app.state.mongo = AsyncIOMotorClient(os.environ['MONGODB_URL'], serverSelectionTimeoutMS=10000, socketTimeoutMS=10000, connectTimeoutMS=10000)
    app.state.redis = Redis.from_url(
        os.environ['REDIS_URL'], socket_connect_timeout=0.2,
        socket_timeout=0.2, retry_on_timeout=False,
    )
    async with httpx.AsyncClient(timeout=30, follow_redirects=False, trust_env=False) as client:
        app.state.http = client
        try:
            yield
        finally:
            app.state.mongo.close()
            await app.state.redis.close()


app = FastAPI(lifespan=lifespan, openapi_url=None, docs_url=None, redoc_url=None)


@app.api_route('/{path:path}', methods=['GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE', 'OPTIONS'])
async def forward(request: Request, path: str):
    parts = path.split('/')
    collection_name = parts[0] if len(parts) == 2 and parts[0] and parts[1] == 'users' else None
    headers = headers_for_forwarding(request.headers.raw)
    content = await request.body()
    target = httpx.URL(os.environ['UPSTREAM_URL']).copy_with(
        raw_path=request.scope['raw_path'] + (b'?' + request.scope['query_string'] if request.scope['query_string'] else b'')
    )
    try:
        upstream = await app.state.http.request(
            request.method, target, headers=headers, content=content
        )
        # v0.2.0 checks these exact values before touching Redis. Only a safe
        # list GET is retried; MongoDB errors may also produce an upstream 500.
        if (collection_name is not None and request.method == 'GET'
                and upstream.status_code == 500
                and request.headers.get('cache-control') not in ('no-store', 'no-cache')):
            logger.warning('Retrying list GET without cache for %r', collection_name)
            bypass_headers = [(k, v) for k, v in headers if k != b'cache-control']
            bypass_headers.append((b'cache-control', b'no-store'))
            upstream = await app.state.http.request(
                request.method, target, headers=bypass_headers, content=content
            )
    except httpx.TimeoutException:
        return JSONResponse({'detail': 'API timeout'}, status_code=504)
    except httpx.RequestError:
        return JSONResponse({'detail': 'API unavailable'}, status_code=502)

    if collection_name is not None and request.method == 'POST' and upstream.is_success:
        try:
            await app.state.redis.delete(users_cache_key(collection_name))
        except RedisError as error:
            logger.warning('Cache invalidation failed for %r (%s)', collection_name, type(error).__name__)

    if request.method == 'GET' and path == '' and upstream.is_success:
        try:
            payload = upstream.json()
            replicas = {}
            for shard, address in payload['shards'].items():
                name, hosts = address.split('/', 1)
                members = hosts.split(',')
                if not name or not all(members):
                    raise ValueError('Invalid shard address')
                replicas[shard] = len(set(members))
            async with asyncio.timeout(STATISTICS_TIMEOUT):
                db = app.state.mongo[os.environ['MONGODB_DATABASE_NAME']]
                for name, collection in payload['collections'].items():
                    rows = await db[name].aggregate([{'$collStats': {'count': {}}}]).to_list(None)
                    if not rows:
                        raise ValueError('Missing shard statistics')
                    collection['shards_count'] = {row['shard']: row['count'] for row in rows}
            payload['replicas_count'] = replicas
            return JSONResponse(payload)
        except (TimeoutError, ValueError, KeyError, TypeError, AttributeError, PyMongoError):
            return JSONResponse({'detail': 'Cluster statistics unavailable'}, status_code=503)
    response = Response(upstream.content, status_code=upstream.status_code)
    # HEAD carries metadata about the upstream representation, not an empty entity.
    response.raw_headers = headers_for_forwarding(upstream.headers.raw, decoded=request.method != 'HEAD')
    location = upstream.headers.get('location')
    if location:
        url = urlsplit(location)
        origin = urlsplit(os.environ['UPSTREAM_URL'])
        if (url.scheme, url.netloc) == (origin.scheme, origin.netloc):
            # An absolute-path reference keeps the public host and the original 3xx.
            response.headers['location'] = urlunsplit(('', '', url.path or '/', url.query, url.fragment))
    return response
