"""Provider readiness checks shared by the API and release evaluators."""
from urllib.parse import urlparse
from typing import Optional


def model_configured(base_url: Optional[str], model: Optional[str], api_key: Optional[str]) -> bool:
    if not base_url or not model:
        return False
    host=(urlparse(base_url).hostname or "").lower()
    local_hosts={"localhost","127.0.0.1","::1"}
    is_local=host in local_hosts or host.endswith(".local")
    # Hosted providers require credentials. Without a key, prefer the explicit
    # deterministic fallback over sending unauthenticated requests.
    return is_local or bool(api_key)
