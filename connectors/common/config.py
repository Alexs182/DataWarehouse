import os


def require_env(name: str, environment: str) -> str:
    value = os.environ[f"{environment}_{name}"]
    if not value:
        raise RuntimeError(f'Environment variable {name!r} is not set')
    return value