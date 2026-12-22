"""Authorization for browser sessions and API access tokens."""
from functools import lru_cache
import os
import jwt
from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

ROLES = {'viewer', 'analyst', 'auditor'}
bearer = HTTPBearer(auto_error=False)


def roles(claims):
    values = claims.get('roles', [])
    if not isinstance(values, list) or not all(isinstance(v, str) for v in values):
        return set()
    return ROLES.intersection(values)


@lru_cache(maxsize=2)
def keys(url):
    return jwt.PyJWKClient(url, timeout=5)


def principal(auth: HTTPAuthorizationCredentials | None = Depends(bearer)):
    if not auth:
        raise HTTPException(401, 'Sign in required', headers={'WWW-Authenticate':'Bearer'})
    issuer = os.getenv('OIDC_ISSUER', '')
    audience = os.getenv('OIDC_AUDIENCE', '')
    url = os.getenv('OIDC_JWKS_URL', '')
    if not issuer.startswith('https://') or not url.startswith('https://') or not audience:
        raise HTTPException(503, 'Identity provider not configured')
    try:
        key = keys(url).get_signing_key_from_jwt(auth.credentials).key
        claims = jwt.decode(auth.credentials, key, algorithms=['RS256'], issuer=issuer,
                            audience=audience, options={'require':['exp','iat','sub','iss','aud']})
    except jwt.PyJWKClientConnectionError:
        raise HTTPException(503, 'Identity provider unreachable') from None
    except (jwt.PyJWTError, ValueError, TypeError):
        raise HTTPException(401, 'Invalid access token') from None
    if not roles(claims):
        raise HTTPException(403, 'No reporting role')
    return claims


def investigate_access(user=Depends(principal)):
    if not roles(user).intersection({'analyst','auditor'}):
        raise HTTPException(403, 'Investigation role required')


def audit_access(user=Depends(principal)):
    if 'auditor' not in roles(user):
        raise HTTPException(403, 'Auditor role required')
