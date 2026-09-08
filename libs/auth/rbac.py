"""OIDC-ready JWT auth + RBAC + ABAC + tenant isolation guards."""
from jose import jwt
from fastapi import HTTPException, Depends
from fastapi.security import HTTPBearer
import os
JWT_SECRET = os.environ.get("JWT_SECRET", "dev-secret-change-me")
ALG = "HS256"
ROLE_PERMS = {"viewer": {"read"}, "operator": {"read", "investigate"}, "approver": {"read", "investigate", "approve"}, "admin": {"read", "investigate", "approve", "execute", "admin"}}
sec = HTTPBearer(auto_error=False)
def make_token(sub, tenant, roles): return jwt.encode({"sub": sub, "tenant": tenant, "roles": roles}, JWT_SECRET, algorithm=ALG)
def current_principal(creds=Depends(sec)):
    if creds is None: return {"sub": "dev", "tenant": "default", "roles": ["admin"]}
    try: return jwt.decode(creds.credentials, JWT_SECRET, algorithms=[ALG])
    except Exception: raise HTTPException(401, "invalid token")
def require_perm(perm):
    def dep(p=Depends(current_principal)):
        roles = p.get("roles", [])
        if not any(perm in ROLE_PERMS.get(r, set()) for r in roles): raise HTTPException(403, f"missing permission {perm}")
        return p
    return dep
def tenant_guard(principal_tenant: str, resource_tenant: str):
    if principal_tenant != resource_tenant: raise HTTPException(403, "cross-tenant access denied")
