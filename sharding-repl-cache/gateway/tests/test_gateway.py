import asyncio
import gzip
import os
import unittest
from unittest.mock import AsyncMock, patch

import httpx
from pymongo.errors import OperationFailure
import app as gateway

os.environ.update(UPSTREAM_URL='http://pymongo_api:8080', MONGODB_DATABASE_NAME='somedb')


class MongoStub:
    def __init__(self, rows=None, error=None, delay=0):
        self.rows = rows
        self.error = error
        self.delay = delay

    def __getitem__(self, key):
        return self

    def aggregate(self, pipeline):
        return self

    async def to_list(self, length):
        await asyncio.sleep(self.delay)
        if self.error:
            raise self.error
        return self.rows


class GatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        gateway.app.state.redis = AsyncMock()

    async def call(self, handler, method='GET', path='/', **kwargs):
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as upstream:
            gateway.app.state.http = upstream
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=gateway.app), base_url='http://public.example:18081') as client:
                return await client.request(method, path, **kwargs)

    def root(self, request):
        return httpx.Response(200, json={'status':'OK', 'cache_enabled':False, 'collections':{'helloDoc':{'documents_count':1000}}, 'shards':{'s1':'s1/a:1,b:1,c:1','s2':'s2/d:1,e:1,f:1'}})

    async def test_enrichment_preserves_contract(self):
        gateway.app.state.mongo = MongoStub([{'shard':'s1','count':496},{'shard':'s2','count':504}])
        r = await self.call(self.root)
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()['replicas_count'], {'s1':3,'s2':3})
        self.assertEqual(r.json()['collections']['helloDoc'], {'documents_count':1000,'shards_count':{'s1':496,'s2':504}})
        self.assertFalse(r.json()['cache_enabled'])

    async def test_statistics_deadline_and_recovery(self):
        gateway.app.state.mongo = MongoStub(delay=1)
        with patch.object(gateway, 'STATISTICS_TIMEOUT', 0.01):
            r = await asyncio.wait_for(self.call(self.root), 0.5)
        self.assertEqual(r.status_code, 503)
        self.assertNotIn('collections', r.json())
        gateway.app.state.mongo = MongoStub([{'shard':'s1','count':1000}])
        self.assertEqual((await self.call(self.root)).status_code, 200)

    async def test_statistics_errors(self):
        for db in [MongoStub([]), MongoStub(error=OperationFailure('failed'))]:
            gateway.app.state.mongo = db
            self.assertEqual((await self.call(self.root)).status_code, 503)
        self.assertEqual((await self.call(lambda req:httpx.Response(200,json={}))).status_code,503)

    async def test_post_bytes_query_headers_and_no_retry(self):
        calls=[]
        def handler(req):
            calls.append(req)
            self.assertEqual(req.url.raw_path,b'/helloDoc/users?a=1&a=2&name=%D1%8F')
            self.assertEqual(req.content,b'{"name":"test","age":30}')
            self.assertEqual(req.headers['x-client'],'yes')
            self.assertNotIn('x-hop',req.headers)
            return httpx.Response(201,content=b'{"id":"abc"}',headers={'Content-Type':'application/json','X-Result':'yes','Connection':'x-secret','x-secret':'drop'})
        r=await self.call(handler,'POST','/helloDoc/users?a=1&a=2&name=%D1%8F',content=b'{"name":"test","age":30}',headers={'x-client':'yes','Connection':'x-hop','x-hop':'drop'})
        self.assertEqual(len(calls),1)
        self.assertEqual(r.status_code,201)
        self.assertEqual(r.content,b'{"id":"abc"}')
        self.assertEqual(r.headers['x-result'],'yes')
        self.assertNotIn('x-secret',r.headers)

    async def test_redirect_locations(self):
        for original,expected in [('http://pymongo_api:8080/docs?q=x#part','/docs?q=x#part'),('https://example.org/a','https://example.org/a'),('/relative','/relative')]:
            calls=[]
            def handler(req):
                calls.append(req)
                return httpx.Response(307,headers={'Location':original})
            r=await self.call(handler,'POST','/redirect',content=b'body')
            self.assertEqual(r.status_code,307)
            self.assertEqual(r.headers['location'],expected)
            self.assertEqual(len(calls),1)

    async def test_head_and_compression(self):
        r=await self.call(lambda req:httpx.Response(200,headers={'Content-Length':'123','Content-Type':'text/html'}),'HEAD','/docs')
        self.assertEqual(r.headers['content-length'],'123')
        self.assertEqual(r.content,b'')
        data=b'hello compressed world'
        r=await self.call(lambda req:httpx.Response(200,content=gzip.compress(data),headers={'Content-Encoding':'gzip','Content-Type':'text/plain'}),'GET','/data')
        self.assertEqual(r.content,data)
        self.assertNotIn('content-encoding',r.headers)

    async def test_errors_and_status_passthrough(self):
        for error,status in [(httpx.ConnectError('offline'),502),(httpx.ReadTimeout('slow'),504)]:
            calls=[]
            def handler(req):
                calls.append(req)
                raise error
            r=await self.call(handler,'POST','/helloDoc/users',content=b'{}')
            self.assertEqual(r.status_code,status)
            self.assertEqual(len(calls),1)
        for status in [404,422,500]:
            r=await self.call(lambda req:httpx.Response(status,json={'detail':'original'}),'GET','/missing')
            self.assertEqual(r.status_code,status)
            self.assertEqual(r.json(),{'detail':'original'})

    async def test_no_cache(self):
        calls=[]
        def handler(req):
            calls.append(req)
            return httpx.Response(200,json={'number':len(calls)})
        self.assertEqual((await self.call(handler,'GET','/users')).json()['number'],1)
        self.assertEqual((await self.call(handler,'GET','/users')).json()['number'],2)


if __name__=='__main__':
    unittest.main()
