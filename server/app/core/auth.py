"""
Auth utilities: password hashing (bcrypt via passlib) and JWT issue/verify.

WebSocket auth note: browsers can't set custom headers on a WebSocket
handshake, so the JWT is passed as a query parameter on the WS connect
URL (`ws://.../ws?token=...`) rather than an Authorization header. This
is a common, accepted pattern for WS auth -- the tradeoff (token visible
in server access logs / browser history) is called out explicitly in
docs/SECURITY_NOTES.md along with the mitigation (short-lived tokens +
HTTPS/WSS in any real deployment).
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from jose import JWTError, jwt
from passlib.context import CryptContext

from app.core.config import get_settings

settings = get_settings()
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")


def hash_password(password: str) -> str:
    return pwd_context.hash(password)


def verify_password(plain_password: str, password_hash: str) -> bool:
    return pwd_context.verify(plain_password, password_hash)


def create_access_token(user_id: str, username: str) -> str:
    expire = datetime.now(timezone.utc) + timedelta(minutes=settings.access_token_expire_minutes)
    payload = {"sub": user_id, "username": username, "exp": expire}
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


class InvalidTokenError(Exception):
    pass


def decode_access_token(token: str) -> dict:
    try:
        payload = jwt.decode(token, settings.jwt_secret, algorithms=[settings.jwt_algorithm])
    except JWTError as e:
        raise InvalidTokenError(str(e)) from e
    if "sub" not in payload:
        raise InvalidTokenError("missing subject claim")
    return payload
