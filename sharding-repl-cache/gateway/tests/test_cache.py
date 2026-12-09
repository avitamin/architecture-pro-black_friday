import asyncio
import json
import os
import subprocess
import sys
import unittest
from unittest.mock import AsyncMock

import httpx
from redis.exceptions import ConnectionError, ResponseError, TimeoutError

import app as gateway
from cache_keys import users_cache_key


class CacheGatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        os.environ['UPSTREAM_URL'] = 'http://pymongo_api:8080'
        self.redis = gateway.app.state.redis = AsyncMock()

    async def call(self, handler, method='GET', path='/helloDoc/users', **kwargs):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as upstream:
            gateway.app.state.http = upstream
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=gateway.app), base_url='http://public.example') as client:
                return await client.request(method, path, **kwargs)

    async def test_fallback_preserves_request_and_response(self):
        calls = []

        def handler(request):
            calls.append(request)
            self.assertEqual(request.url.raw_path, b'/helloDoc/users?q=1&q=2')
            self.assertEqual(request.headers['x-client'], 'test')
            self.assertEqual(request.content, b'body')
            if len(calls) == 1:
                self.assertEqual(request.headers['cache-control'], 'max-age=0')
                return httpx.Response(500)
            self.assertEqual(request.headers.get_list('cache-control'), ['no-store'])
            return httpx.Response(200, json={'users': []}, headers={'X-Upstream': 'yes'})

        response = await self.call(handler, path='/helloDoc/users?q=1&q=2', content=b'body',
                                   headers={'Cache-Control': 'max-age=0', 'X-Client': 'test'})
        self.assertEqual(len(calls), 2)
        self.assertEqual(response.json(), {'users': []})
        self.assertEqual(response.headers['x-upstream'], 'yes')
        self.redis.delete.assert_not_awaited()

    async def test_retry_is_bounded_and_preserves_failure(self):
        for result, expected in [(httpx.Response(500, text='db error'), 500),
                                 (httpx.ReadTimeout('slow'), 504),
                                 (httpx.ConnectError('offline'), 502)]:
            calls = []

            def handler(request):
                calls.append(request)
                if len(calls) == 1:
                    return httpx.Response(500)
                if isinstance(result, Exception):
                    raise result
                return result

            response = await self.call(handler)
            self.assertEqual(response.status_code, expected)
            self.assertEqual(len(calls), 2)
            if expected == 500:
                self.assertEqual(response.text, 'db error')

    async def test_no_retry_outside_cache_failure(self):
        cases = [('GET', '/helloDoc/users', status, {}) for status in (200, 304, 404, 422, 502, 503)]
        cases += [('GET', path, 500, {}) for path in ('/helloDoc/count', '/helloDoc/users/name', '/helloDoc/users/')]
        cases += [(method, '/helloDoc/users', 500, {}) for method in ('POST', 'PUT', 'PATCH', 'DELETE', 'HEAD')]
        cases += [('GET', '/helloDoc/users', 500, {'Cache-Control': value}) for value in ('no-store', 'no-cache')]
        for method, path, status, headers in cases:
            calls = []

            def handler(request):
                calls.append(request)
                return httpx.Response(status)

            response = await self.call(handler, method, path, headers=headers)
            self.assertEqual(response.status_code, status)
            self.assertEqual(len(calls), 1)
        for error, status in [(httpx.ReadTimeout('slow'), 504), (httpx.ConnectError('offline'), 502)]:
            handler = AsyncMock(side_effect=error)
            self.assertEqual((await self.call(handler)).status_code, status)
            self.assertEqual(handler.await_count, 1)

    async def test_invalidation_only_after_successful_collection_post(self):
        for collection in ('helloDoc', 'other', 'пользователи', "a'b"):
            self.redis.delete.reset_mock()

            def handler(request):
                self.redis.delete.assert_not_awaited()
                return httpx.Response(201, json={'id': 'new'}, headers={'X-Upstream': 'created'})

            response = await self.call(handler, 'POST', f'/{collection}/users?q=1', json={'name': 'new', 'age': 1})
            self.assertEqual(response.status_code, 201)
            self.assertEqual(response.json(), {'id': 'new'})
            self.assertEqual(response.headers['x-upstream'], 'created')
            self.redis.delete.assert_awaited_once_with(users_cache_key(collection))

        for status in (307, 400, 422, 500):
            self.redis.delete.reset_mock()
            response = await self.call(lambda request: httpx.Response(status), 'POST')
            self.assertEqual(response.status_code, status)
            self.redis.delete.assert_not_awaited()
        self.redis.delete.reset_mock()
        await self.call(lambda request: httpx.Response(201), 'POST', '/other/route')
        self.redis.delete.assert_not_awaited()

    async def test_failed_invalidation_preserves_success_and_does_not_repeat_post(self):
        for error in (ConnectionError('offline'), TimeoutError('slow'), ResponseError('denied')):
            self.redis.delete.side_effect = error
            handler = AsyncMock(return_value=httpx.Response(201, json={'id': 'created'}))
            with self.assertLogs('app', level='WARNING') as logs:
                response = await self.call(handler, 'POST')
            self.assertEqual(response.status_code, 201)
            self.assertEqual(response.json(), {'id': 'created'})
            self.assertEqual(handler.await_count, 1)
            self.assertIn('Cache invalidation failed', logs.output[0])


class PinnedImageContractTests(unittest.TestCase):
    def test_real_decorator_keys_bypass_and_set_failure(self):
        # Import /app/app.py in a separate process so its FastAPI/cache globals
        # cannot replace the gateway. No real database or Redis is contacted.
        script = r'''
import asyncio, importlib.util, json, logging, logging.config, os, sys
import httpx
from importlib.metadata import version
sys.path.insert(0, '/app')
os.environ['MONGODB_URL'] = 'mongodb://unused:27017'
os.environ['MONGODB_DATABASE_NAME'] = 'unused'
os.environ['REDIS_URL'] = 'redis://unused:6379'
import app as api
from fastapi_cache import FastAPICache
from redis.exceptions import ConnectionError, TimeoutError, ResponseError
logging.disable(logging.CRITICAL)
assert version('fastapi-cache2') == '0.2.0'
assert version('redis') == '4.4.2'

class Backend:
    mode = 'hit'
    error = ConnectionError
    gets = sets = 0
    async def get_with_ttl(self, key):
        self.key = key
        self.gets += 1
        if self.mode == 'read': raise self.error('synthetic read failure')
        return (60, '{"users": []}') if self.mode == 'hit' else (0, None)
    async def set(self, *args):
        self.sets += 1
        raise self.error('synthetic SET failure')

class Database:
    calls = 0
    def get_collection(self, name): return self
    def find(self):
        self.calls += 1
        return self
    async def to_list(self, count): return []

async def main():
    backend = Backend()
    api.db = Database()
    api.time.sleep = lambda seconds: None
    FastAPICache.init(backend, prefix='api:cache')
    keys = {}
    async def call(name, bypass=None):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app, raise_app_exceptions=False), base_url='http://api') as client:
            return await client.get('/' + name + '/users', headers={} if bypass is None else {'Cache-Control': bypass})
    for name in ('helloDoc', 'other', 'пользователи', "a'b"):
        await call(name)
        keys[name] = backend.key
    for error in (ConnectionError, TimeoutError, ResponseError):
        backend.error = error
        for mode in ('read', 'write'):
            backend.mode = mode
            result = await call('helloDoc')
            assert result.status_code == 500
            for directive in ('no-store', 'no-cache'):
                before = (backend.gets, backend.sets, api.db.calls)
                result = await call('helloDoc', bypass=directive)
                assert result.status_code == 200 and result.json() == {'users': []}
                assert (backend.gets, backend.sets, api.db.calls) == (before[0], before[1], before[2] + 1)
    # Exercise both registered ASGI applications, including FastAPI injection.
    spec = importlib.util.spec_from_file_location('tested_gateway', os.path.join(os.getcwd(), 'app.py'))
    gateway = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gateway)
    os.environ['UPSTREAM_URL'] = 'http://api'
    backend.mode = 'read'
    backend.error = ConnectionError
    history = []
    async def record(request):
        history.append(request.headers.get('cache-control'))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app, raise_app_exceptions=False), event_hooks={'request': [record]}) as upstream:
        gateway.app.state.http = upstream
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=gateway.app), base_url='http://public') as client:
            for directive in (None, 'no-store', 'no-cache'):
                history.clear()
                before = (backend.gets, backend.sets, api.db.calls)
                response = await client.get('/helloDoc/users', headers={} if directive is None else {'Cache-Control': directive})
                assert response.status_code == 200 and response.json() == {'users': []}
                assert history == ([None, 'no-store'] if directive is None else [directive])
                assert (backend.gets, backend.sets, api.db.calls) == (before[0] + (directive is None), before[1], before[2] + 1)
    api.client.close()
    print(json.dumps(keys))
asyncio.run(main())
'''
        result = subprocess.run([sys.executable, '-B', '-c', script], check=True, capture_output=True, text=True, timeout=15)
        for collection, key in json.loads(result.stdout).items():
            self.assertEqual(users_cache_key(collection), key)
        self.assertNotEqual(users_cache_key('helloDoc'), users_cache_key('other'))


class ExpiringBackend:
    """Deterministic clock for the documented cache consistency limitations."""
    def __init__(self):
        self.now = 0
        self.values = {}
        self.fail_delete = False

    async def get_with_ttl(self, key):
        value, expiry = self.values.get(key, (None, 0))
        return (int(expiry - self.now), value) if expiry > self.now else (0, None)

    async def set(self, key, value, expire):
        self.values[key] = (value, self.now + expire)

    async def delete(self, key):
        if self.fail_delete:
            raise ConnectionError('invalidation unavailable')
        self.values.pop(key, None)


class ConsistencyLimitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from fastapi_cache import FastAPICache
        from fastapi_cache.decorator import cache
        self.cache_class = FastAPICache
        self.backend = gateway.app.state.redis = ExpiringBackend()
        FastAPICache.reset()
        FastAPICache.init(self.backend, prefix='api:cache')
        self.users = ['old']
        self.read_started = asyncio.Event()
        self.finish_read = asyncio.Event()
        self.finish_read.set()

        async def list_users(collection_name):
            snapshot = list(self.users)
            self.read_started.set()
            await self.finish_read.wait()
            return {'users': snapshot}

        list_users.__module__ = 'app'
        self.endpoint = cache(expire=60)(list_users)

    async def asyncTearDown(self):
        self.cache_class.reset()

    async def get_users(self):
        from starlette.requests import Request
        from starlette.responses import Response
        request = Request({'type': 'http', 'method': 'GET', 'path': '/helloDoc/users', 'headers': []})
        return await self.endpoint(collection_name='helloDoc', request=request, response=Response())

    async def post_user(self):
        async def handler(request):
            self.users.append('new')
            return httpx.Response(201)
        os.environ['UPSTREAM_URL'] = 'http://pymongo_api:8080'
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as upstream:
            gateway.app.state.http = upstream
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=gateway.app), base_url='http://test') as client:
                response = await client.post('/helloDoc/users', json={'name': 'new', 'age': 1})
                self.assertEqual(response.status_code, 201)

    async def test_late_fill_expires_sixty_seconds_after_fill(self):
        self.finish_read.clear()
        reading = asyncio.create_task(self.get_users())
        try:
            await asyncio.wait_for(self.read_started.wait(), 1)
            await self.post_user()
            self.backend.now = 10
        finally:
            self.finish_read.set()
        self.assertEqual(await reading, {'users': ['old']})
        self.backend.now = 69
        self.assertEqual(await self.get_users(), {'users': ['old']})
        self.backend.now = 70
        self.assertEqual(await self.get_users(), {'users': ['old', 'new']})

    async def test_missed_invalidation_recovers_at_expiry(self):
        self.assertEqual(await self.get_users(), {'users': ['old']})
        self.backend.fail_delete = True
        with self.assertLogs('app', level='WARNING'):
            await self.post_user()
        self.backend.fail_delete = False
        self.backend.now = 59
        self.assertEqual(await self.get_users(), {'users': ['old']})
        self.backend.now = 60
        self.assertEqual(await self.get_users(), {'users': ['old', 'new']})
