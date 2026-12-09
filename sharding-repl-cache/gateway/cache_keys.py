import hashlib


def users_cache_key(collection_name: str) -> str:
    """Match app.list_users in kazhem/pymongo_api:1.0.0 / fastapi-cache2 0.2.0.

    The original key includes Python's repr of the function arguments, not the
    HTTP URL. Query parameters do not affect this endpoint's cache key.
    """
    kwargs = {'collection_name': collection_name}
    value = f'app:list_users:():{kwargs}'.encode()
    return 'api:cache::' + hashlib.md5(value, usedforsecurity=False).hexdigest()
