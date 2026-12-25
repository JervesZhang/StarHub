from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.orm import Session

from app.queries import get_by_business_key
from app.auth import CurrentUser, create_token, passwords_match, require_user
from app.db import get_db
from app.exceptions import TokenInvalidError
from app.models import CdcUser
from app.schemas import ErpCurrentUserResponse, LoginRequest
from app.services.sso import SsoLoginService, check_erp_login_rate

router = APIRouter(prefix="/api/v1/auth", tags=["auth"])
_erp_bearer = HTTPBearer(auto_error=False)


def extract_bearer_token(credentials: HTTPAuthorizationCredentials | None) -> str:
    """从 Authorization: Bearer 读取 ERP token。"""
    if credentials is None or credentials.scheme.lower() != "bearer":
        raise TokenInvalidError("missing token")
    token = (credentials.credentials or "").strip()
    if not token:
        raise TokenInvalidError("missing token")
    return token


@router.post("/login")
def login(body: LoginRequest, db: Session = Depends(get_db)):
    row = get_by_business_key(db, CdcUser, body.username.strip())
    stored = row.password_hash if row is not None and row.enabled else None
    ok = passwords_match(body.password, stored)
    if row is None or not row.enabled or not ok:
        raise HTTPException(status_code=401, detail="invalid username or password")
    return {
        "token": create_token(row.username),
        "user": {"username": row.username, "display_name": row.display_name, "role": row.role},
    }


@router.post("/erp/current-user")
async def handle_erp_callback(
    request: Request,
    credentials: HTTPAuthorizationCredentials | None = Depends(_erp_bearer),
    db: Session = Depends(get_db),
) -> ErpCurrentUserResponse:
    """公开登录接口：用 ERP token 向 ERP 二次验证并确认本地账号。"""
    client = request.client.host if request.client else "unknown"
    check_erp_login_rate(client)
    token = extract_bearer_token(credentials)
    result = await SsoLoginService(db).login_with_erp_token(token)
    return ErpCurrentUserResponse.model_validate(result)


@router.get("/me")
def me(user: CurrentUser = Depends(require_user)):
    return {
        "username": user.username,
        "display_name": user.display_name,
        "email": user.email,
        "member_code": user.member_code,
        "role": user.role,
    }


@router.post("/logout")
def logout(_user: CurrentUser = Depends(require_user)):
    return {"ok": True}
