import os


def require_env(name: str) -> str:
    value = os.getenv(name or '')
    if not value:
        raise RuntimeError(f'Environment variable {name!r} is not set')
    return value