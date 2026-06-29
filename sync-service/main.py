import os
import time
import uuid
import threading
from typing import Optional, Dict, Any

import psycopg2
from psycopg2.extras import Json, RealDictCursor
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import requests


APP_DB_DSN = os.getenv("APP_DB_DSN", "postgresql://app:app@app-db:5432/appdb")
KEYCLOAK_URL = os.getenv("KEYCLOAK_URL", "http://keycloak:8080").rstrip("/")
KEYCLOAK_ADMIN_USERNAME = os.getenv("KEYCLOAK_ADMIN_USERNAME", "admin")
KEYCLOAK_ADMIN_PASSWORD = os.getenv("KEYCLOAK_ADMIN_PASSWORD", "admin")
KEYCLOAK_MASTER_REALM = os.getenv("KEYCLOAK_MASTER_REALM", "master")
KEYCLOAK_TARGET_REALM = os.getenv("KEYCLOAK_TARGET_REALM", "business-platform")
KEYCLOAK_TEST_CLIENT_ID = os.getenv("KEYCLOAK_TEST_CLIENT_ID", "sync-test-client")


app = FastAPI(title="User Sync POC")


class RegisterRequest(BaseModel):
    username: str
    email: str
    password: str
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    role: str = "user"


class KeycloakAdmin:
    def __init__(self) -> None:
        self.session = requests.Session()

    def token(self) -> str:
        url = f"{KEYCLOAK_URL}/realms/{KEYCLOAK_MASTER_REALM}/protocol/openid-connect/token"
        response = self.session.post(
            url,
            data={
                "grant_type": "password",
                "client_id": "admin-cli",
                "username": KEYCLOAK_ADMIN_USERNAME,
                "password": KEYCLOAK_ADMIN_PASSWORD,
            },
            timeout=10,
        )
        response.raise_for_status()
        return response.json()["access_token"]

    def admin_request(self, method: str, path: str, expected=(200,), **kwargs) -> requests.Response:
        url = f"{KEYCLOAK_URL}{path}"
        headers = kwargs.pop("headers", {})
        headers["Authorization"] = f"Bearer {self.token()}"

        response = self.session.request(
            method,
            url,
            headers=headers,
            timeout=15,
            **kwargs,
        )

        if response.status_code not in expected:
            raise RuntimeError(
                f"Keycloak {method} {path} failed: {response.status_code} {response.text}"
            )

        return response

    def ensure_realm(self) -> None:
        response = self.admin_request(
            "GET",
            f"/admin/realms/{KEYCLOAK_TARGET_REALM}",
            expected=(200, 404),
        )

        if response.status_code == 404:
            self.admin_request(
                "POST",
                "/admin/realms",
                expected=(201,),
                json={
                    "realm": KEYCLOAK_TARGET_REALM,
                    "enabled": True,
                },
            )

    def ensure_role(self, role_name: str) -> Dict[str, Any]:
        response = self.admin_request(
            "GET",
            f"/admin/realms/{KEYCLOAK_TARGET_REALM}/roles/{role_name}",
            expected=(200, 404),
        )

        if response.status_code == 404:
            self.admin_request(
                "POST",
                f"/admin/realms/{KEYCLOAK_TARGET_REALM}/roles",
                expected=(201,),
                json={"name": role_name},
            )

            response = self.admin_request(
                "GET",
                f"/admin/realms/{KEYCLOAK_TARGET_REALM}/roles/{role_name}",
                expected=(200,),
            )

        return response.json()

    def ensure_public_test_client(self) -> None:
        response = self.admin_request(
            "GET",
            f"/admin/realms/{KEYCLOAK_TARGET_REALM}/clients",
            expected=(200,),
            params={"clientId": KEYCLOAK_TEST_CLIENT_ID},
        )

        if response.json():
            return

        self.admin_request(
            "POST",
            f"/admin/realms/{KEYCLOAK_TARGET_REALM}/clients",
            expected=(201,),
            json={
                "clientId": KEYCLOAK_TEST_CLIENT_ID,
                "enabled": True,
                "publicClient": True,
                "directAccessGrantsEnabled": True,
                "standardFlowEnabled": True,
                "redirectUris": ["*"],
            },
        )

    def find_user_id(self, username: str) -> Optional[str]:
        response = self.admin_request(
            "GET",
            f"/admin/realms/{KEYCLOAK_TARGET_REALM}/users",
            expected=(200,),
            params={
                "username": username,
                "exact": "true",
            },
        )

        for user in response.json():
            if user.get("username") == username:
                return user.get("id")

        return None

    def create_or_get_user(self, payload: Dict[str, Any]) -> str:
        existing_id = self.find_user_id(payload["username"])
        if existing_id:
            return existing_id

        response = self.admin_request(
            "POST",
            f"/admin/realms/{KEYCLOAK_TARGET_REALM}/users",
            expected=(201, 409),
            json={
                "username": payload["username"],
                "email": payload["email"],
                "firstName": payload.get("first_name") or "",
                "lastName": payload.get("last_name") or "",
                "enabled": True,
                "emailVerified": True,
            },
        )

        if response.status_code == 409:
            existing_id = self.find_user_id(payload["username"])
            if existing_id:
                return existing_id
            raise RuntimeError("User conflict in Keycloak, but user cannot be found")

        user_id = self.find_user_id(payload["username"])
        if not user_id:
            raise RuntimeError("User created in Keycloak, but user id cannot be found")

        return user_id

    def reset_password(self, user_id: str, password: str) -> None:
        self.admin_request(
            "PUT",
            f"/admin/realms/{KEYCLOAK_TARGET_REALM}/users/{user_id}/reset-password",
            expected=(204,),
            json={
                "type": "password",
                "value": password,
                "temporary": False,
            },
        )

    def assign_realm_role(self, user_id: str, role_name: str) -> None:
        role = self.ensure_role(role_name)

        self.admin_request(
            "POST",
            f"/admin/realms/{KEYCLOAK_TARGET_REALM}/users/{user_id}/role-mappings/realm",
            expected=(204,),
            json=[role],
        )

    def setup(self) -> None:
        self.ensure_realm()
        self.ensure_role("user")
        self.ensure_public_test_client()


def db_conn():
    return psycopg2.connect(APP_DB_DSN)


def init_db() -> None:
    while True:
        try:
            with db_conn() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS app_users (
                            id UUID PRIMARY KEY,
                            keycloak_user_id TEXT NULL,
                            username TEXT UNIQUE NOT NULL,
                            email TEXT UNIQUE NOT NULL,
                            first_name TEXT NULL,
                            last_name TEXT NULL,
                            role_name TEXT NOT NULL DEFAULT 'user',
                            status TEXT NOT NULL DEFAULT 'PENDING_SYNC',
                            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                        );
                        """
                    )

                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS user_sync_outbox (
                            id UUID PRIMARY KEY,
                            event_type TEXT NOT NULL,
                            aggregate_id UUID NOT NULL,
                            payload JSONB NOT NULL,
                            status TEXT NOT NULL DEFAULT 'PENDING',
                            retry_count INT NOT NULL DEFAULT 0,
                            last_error TEXT NULL,
                            locked_at TIMESTAMPTZ NULL,
                            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                        );
                        """
                    )

            return

        except Exception as exc:
            print(f"Waiting for app database: {exc}", flush=True)
            time.sleep(2)


def wait_for_keycloak() -> KeycloakAdmin:
    kc = KeycloakAdmin()

    while True:
        try:
            kc.setup()
            print("Keycloak setup is ready", flush=True)
            return kc

        except Exception as exc:
            print(f"Waiting for Keycloak: {exc}", flush=True)
            time.sleep(5)


def take_pending_event() -> Optional[Dict[str, Any]]:
    with db_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT id, event_type, aggregate_id, payload, retry_count
                FROM user_sync_outbox
                WHERE status = 'PENDING'
                   OR (status = 'PROCESSING' AND updated_at < NOW() - INTERVAL '2 minutes')
                ORDER BY created_at
                LIMIT 1
                FOR UPDATE SKIP LOCKED;
                """
            )

            row = cur.fetchone()
            if not row:
                return None

            cur.execute(
                """
                UPDATE user_sync_outbox
                SET status = 'PROCESSING',
                    locked_at = NOW(),
                    updated_at = NOW()
                WHERE id = %s;
                """,
                (row["id"],),
            )

            return dict(row)


def mark_event_synced(
    event_id: str,
    app_user_id: str,
    keycloak_user_id: str,
    clean_payload: Dict[str, Any],
) -> None:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE app_users
                SET keycloak_user_id = %s,
                    status = 'SYNCED',
                    updated_at = NOW()
                WHERE id = %s;
                """,
                (keycloak_user_id, app_user_id),
            )

            cur.execute(
                """
                UPDATE user_sync_outbox
                SET status = 'SYNCED',
                    payload = %s,
                    last_error = NULL,
                    updated_at = NOW()
                WHERE id = %s;
                """,
                (Json(clean_payload), event_id),
            )


def mark_event_failed(event_id: str, error: str) -> None:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE user_sync_outbox
                SET status = CASE WHEN retry_count >= 20 THEN 'FAILED' ELSE 'PENDING' END,
                    retry_count = retry_count + 1,
                    last_error = %s,
                    updated_at = NOW()
                WHERE id = %s;
                """,
                (error[:2000], event_id),
            )


def sync_user_created(kc: KeycloakAdmin, event: Dict[str, Any]) -> None:
    payload = event["payload"]

    keycloak_user_id = kc.create_or_get_user(payload)

    if payload.get("password"):
        kc.reset_password(keycloak_user_id, payload["password"])

    kc.assign_realm_role(
        keycloak_user_id,
        payload.get("role", "user"),
    )

    clean_payload = dict(payload)
    clean_payload.pop("password", None)

    mark_event_synced(
        str(event["id"]),
        payload["user_id"],
        keycloak_user_id,
        clean_payload,
    )


def worker_loop() -> None:
    kc = wait_for_keycloak()

    while True:
        event = take_pending_event()

        if not event:
            time.sleep(2)
            continue

        try:
            if event["event_type"] == "USER_CREATED":
                sync_user_created(kc, event)
            else:
                raise RuntimeError(f"Unsupported event_type: {event['event_type']}")

        except Exception as exc:
            print(f"Sync failed for event {event['id']}: {exc}", flush=True)
            mark_event_failed(str(event["id"]), str(exc))
            time.sleep(2)


@app.on_event("startup")
def startup() -> None:
    init_db()
    threading.Thread(target=worker_loop, daemon=True).start()


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/users/register")
def register_user(request: RegisterRequest):
    user_id = str(uuid.uuid4())
    event_id = str(uuid.uuid4())

    payload = {
        "user_id": user_id,
        "username": request.username,
        "email": request.email,
        "password": request.password,
        "first_name": request.first_name,
        "last_name": request.last_name,
        "role": request.role,
    }

    try:
        with db_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO app_users
                    (id, username, email, first_name, last_name, role_name, status)
                    VALUES (%s, %s, %s, %s, %s, %s, 'PENDING_SYNC');
                    """,
                    (
                        user_id,
                        request.username,
                        request.email,
                        request.first_name,
                        request.last_name,
                        request.role,
                    ),
                )

                cur.execute(
                    """
                    INSERT INTO user_sync_outbox
                    (id, event_type, aggregate_id, payload, status)
                    VALUES (%s, 'USER_CREATED', %s, %s, 'PENDING');
                    """,
                    (event_id, user_id, Json(payload)),
                )

    except psycopg2.errors.UniqueViolation:
        raise HTTPException(status_code=409, detail="username or email already exists")

    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc))

    return {
        "user_id": user_id,
        "sync_status": "PENDING_SYNC",
        "message": "User saved in app database. Sync worker will create it in Keycloak.",
    }


@app.get("/users/{user_id}/sync-status")
def get_sync_status(user_id: str):
    with db_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT u.id,
                       u.username,
                       u.email,
                       u.status AS user_status,
                       u.keycloak_user_id,
                       o.status AS outbox_status,
                       o.retry_count,
                       o.last_error
                FROM app_users u
                LEFT JOIN user_sync_outbox o ON o.aggregate_id = u.id
                WHERE u.id = %s
                ORDER BY o.created_at DESC
                LIMIT 1;
                """,
                (user_id,),
            )

            row = cur.fetchone()

            if not row:
                raise HTTPException(status_code=404, detail="user not found")

            return row


@app.get("/users")
def list_users():
    with db_conn() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT id, username, email, status, keycloak_user_id, created_at, updated_at
                FROM app_users
                ORDER BY created_at DESC
                LIMIT 50;
                """
            )

            return cur.fetchall()


# =========================
# Simple Web UI + Auth APIs
# =========================

from fastapi import Request, Response
from fastapi.responses import HTMLResponse, JSONResponse


class LoginRequest(BaseModel):
    username: str
    password: str


@app.get("/", response_class=HTMLResponse)
def home_page():
    return """
<!DOCTYPE html>
<html>
<head>
    <title>Keycloak Sync POC</title>
    <style>
        body {
            font-family: Arial, sans-serif;
            background: #f4f6f8;
            margin: 0;
            padding: 30px;
        }
        .container {
            max-width: 900px;
            margin: auto;
        }
        .card {
            background: white;
            padding: 20px;
            margin-bottom: 20px;
            border-radius: 10px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.08);
        }
        h1, h2 {
            margin-top: 0;
        }
        input {
            display: block;
            width: 100%;
            padding: 10px;
            margin: 8px 0;
            box-sizing: border-box;
        }
        button {
            padding: 10px 16px;
            cursor: pointer;
            border: none;
            background: #2563eb;
            color: white;
            border-radius: 6px;
            margin-top: 8px;
        }
        button.logout {
            background: #dc2626;
        }
        pre {
            background: #111827;
            color: #e5e7eb;
            padding: 15px;
            border-radius: 8px;
            overflow: auto;
        }
    </style>
</head>
<body>
<div class="container">
    <h1>Keycloak Sync POC</h1>

    <div class="card">
        <h2>Register Account</h2>
        <input id="reg_username" placeholder="Username" value="mandour_web_1" />
        <input id="reg_email" placeholder="Email" value="mandour_web_1@test.com" />
        <input id="reg_password" placeholder="Password" type="password" value="123456" />
        <input id="reg_first_name" placeholder="First Name" value="Ahmed" />
        <input id="reg_last_name" placeholder="Last Name" value="Mandour" />
        <input id="reg_role" placeholder="Role" value="user" />
        <button onclick="registerUser()">Register</button>
    </div>

    <div class="card">
        <h2>Login</h2>
        <input id="login_username" placeholder="Username" value="mandour_web_1" />
        <input id="login_password" placeholder="Password" type="password" value="123456" />
        <button onclick="login()">Login</button>
    </div>

    <div class="card">
        <h2>Session</h2>
        <button onclick="me()">Check Current User</button>
        <button class="logout" onclick="logout()">Logout</button>
    </div>

    <div class="card">
        <h2>Response</h2>
        <pre id="output">Ready...</pre>
    </div>
</div>

<script>
function show(data) {
    document.getElementById("output").textContent =
        typeof data === "string" ? data : JSON.stringify(data, null, 2);
}

async function registerUser() {
    const body = {
        username: document.getElementById("reg_username").value,
        email: document.getElementById("reg_email").value,
        password: document.getElementById("reg_password").value,
        first_name: document.getElementById("reg_first_name").value,
        last_name: document.getElementById("reg_last_name").value,
        role: document.getElementById("reg_role").value
    };

    const res = await fetch("/users/register", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify(body)
    });

    const data = await res.json();
    show(data);

    if (data.user_id) {
        setTimeout(() => checkSyncStatus(data.user_id), 2500);
    }
}

async function checkSyncStatus(userId) {
    const res = await fetch(`/users/${userId}/sync-status`);
    const data = await res.json();
    show({
        message: "Register done. Current sync status:",
        sync: data
    });
}

async function login() {
    const body = {
        username: document.getElementById("login_username").value,
        password: document.getElementById("login_password").value
    };

    const res = await fetch("/auth/login", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify(body),
        credentials: "same-origin"
    });

    const data = await res.json();
    show(data);
}

async function me() {
    const res = await fetch("/auth/me", {
        method: "GET",
        credentials: "same-origin"
    });

    const data = await res.json();
    show(data);
}

async function logout() {
    const res = await fetch("/auth/logout", {
        method: "POST",
        credentials: "same-origin"
    });

    const data = await res.json();
    show(data);
}
</script>
</body>
</html>
"""


@app.post("/auth/login")
def login_user(request: LoginRequest):
    token_url = f"{KEYCLOAK_URL}/realms/{KEYCLOAK_TARGET_REALM}/protocol/openid-connect/token"

    kc_response = requests.post(
        token_url,
        data={
            "client_id": KEYCLOAK_TEST_CLIENT_ID,
            "grant_type": "password",
            "username": request.username,
            "password": request.password,
            "scope": "openid",
        },
        timeout=10,
    )

    if kc_response.status_code != 200:
        return JSONResponse(
            status_code=401,
            content={
                "message": "Login failed",
                "keycloak_status": kc_response.status_code,
                "keycloak_response": kc_response.text,
            },
        )

    token_data = kc_response.json()

    response = JSONResponse(
        content={
            "message": "Login successful",
            "token_type": token_data.get("token_type"),
            "expires_in": token_data.get("expires_in"),
        }
    )

    response.set_cookie(
        key="access_token",
        value=token_data["access_token"],
        httponly=True,
        samesite="lax",
        secure=False,
        max_age=token_data.get("expires_in", 300),
    )

    response.set_cookie(
        key="refresh_token",
        value=token_data["refresh_token"],
        httponly=True,
        samesite="lax",
        secure=False,
        max_age=token_data.get("refresh_expires_in", 1800),
    )

    return response


@app.get("/auth/me")
def current_user(request: Request):
    access_token = request.cookies.get("access_token")

    if not access_token:
        return JSONResponse(
            status_code=401,
            content={"message": "Not logged in"},
        )

    userinfo_url = f"{KEYCLOAK_URL}/realms/{KEYCLOAK_TARGET_REALM}/protocol/openid-connect/userinfo"

    kc_response = requests.get(
        userinfo_url,
        headers={"Authorization": f"Bearer {access_token}"},
        timeout=10,
    )

    if kc_response.status_code != 200:
        return JSONResponse(
            status_code=401,
            content={
                "message": "Invalid or expired session",
                "keycloak_status": kc_response.status_code,
                "keycloak_response": kc_response.text,
            },
        )

    return {
        "message": "Logged in",
        "user": kc_response.json(),
    }


@app.post("/auth/logout")
def logout_user(request: Request):
    refresh_token = request.cookies.get("refresh_token")

    if refresh_token:
        logout_url = f"{KEYCLOAK_URL}/realms/{KEYCLOAK_TARGET_REALM}/protocol/openid-connect/logout"

        try:
            requests.post(
                logout_url,
                data={
                    "client_id": KEYCLOAK_TEST_CLIENT_ID,
                    "refresh_token": refresh_token,
                },
                timeout=10,
            )
        except Exception:
            pass

    response = JSONResponse(content={"message": "Logged out"})
    response.delete_cookie("access_token")
    response.delete_cookie("refresh_token")

    return response


# =========================
# Simple Web UI + Auth APIs
# =========================

from fastapi import Request, Response
from fastapi.responses import HTMLResponse, JSONResponse


class LoginRequest(BaseModel):
    username: str
    password: str


@app.get("/", response_class=HTMLResponse)
def home_page():
    return """
<!DOCTYPE html>
<html>
<head>
    <title>Keycloak Sync POC</title>
    <style>
        body {
            font-family: Arial, sans-serif;
            background: #f4f6f8;
            margin: 0;
            padding: 30px;
        }
        .container {
            max-width: 900px;
            margin: auto;
        }
        .card {
            background: white;
            padding: 20px;
            margin-bottom: 20px;
            border-radius: 10px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.08);
        }
        h1, h2 {
            margin-top: 0;
        }
        input {
            display: block;
            width: 100%;
            padding: 10px;
            margin: 8px 0;
            box-sizing: border-box;
        }
        button {
            padding: 10px 16px;
            cursor: pointer;
            border: none;
            background: #2563eb;
            color: white;
            border-radius: 6px;
            margin-top: 8px;
        }
        button.logout {
            background: #dc2626;
        }
        pre {
            background: #111827;
            color: #e5e7eb;
            padding: 15px;
            border-radius: 8px;
            overflow: auto;
        }
    </style>
</head>
<body>
<div class="container">
    <h1>Keycloak Sync POC</h1>

    <div class="card">
        <h2>Register Account</h2>
        <input id="reg_username" placeholder="Username" value="mandour_web_1" />
        <input id="reg_email" placeholder="Email" value="mandour_web_1@test.com" />
        <input id="reg_password" placeholder="Password" type="password" value="123456" />
        <input id="reg_first_name" placeholder="First Name" value="Ahmed" />
        <input id="reg_last_name" placeholder="Last Name" value="Mandour" />
        <input id="reg_role" placeholder="Role" value="user" />
        <button onclick="registerUser()">Register</button>
    </div>

    <div class="card">
        <h2>Login</h2>
        <input id="login_username" placeholder="Username" value="mandour_web_1" />
        <input id="login_password" placeholder="Password" type="password" value="123456" />
        <button onclick="login()">Login</button>
    </div>

    <div class="card">
        <h2>Session</h2>
        <button onclick="me()">Check Current User</button>
        <button class="logout" onclick="logout()">Logout</button>
    </div>

    <div class="card">
        <h2>Response</h2>
        <pre id="output">Ready...</pre>
    </div>
</div>

<script>
function show(data) {
    document.getElementById("output").textContent =
        typeof data === "string" ? data : JSON.stringify(data, null, 2);
}

async function registerUser() {
    const body = {
        username: document.getElementById("reg_username").value,
        email: document.getElementById("reg_email").value,
        password: document.getElementById("reg_password").value,
        first_name: document.getElementById("reg_first_name").value,
        last_name: document.getElementById("reg_last_name").value,
        role: document.getElementById("reg_role").value
    };

    const res = await fetch("/users/register", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify(body)
    });

    const data = await res.json();
    show(data);

    if (data.user_id) {
        setTimeout(() => checkSyncStatus(data.user_id), 2500);
    }
}

async function checkSyncStatus(userId) {
    const res = await fetch(`/users/${userId}/sync-status`);
    const data = await res.json();
    show({
        message: "Register done. Current sync status:",
        sync: data
    });
}

async function login() {
    const body = {
        username: document.getElementById("login_username").value,
        password: document.getElementById("login_password").value
    };

    const res = await fetch("/auth/login", {
        method: "POST",
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify(body),
        credentials: "same-origin"
    });

    const data = await res.json();
    show(data);
}

async function me() {
    const res = await fetch("/auth/me", {
        method: "GET",
        credentials: "same-origin"
    });

    const data = await res.json();
    show(data);
}

async function logout() {
    const res = await fetch("/auth/logout", {
        method: "POST",
        credentials: "same-origin"
    });

    const data = await res.json();
    show(data);
}
</script>
</body>
</html>
"""


@app.post("/auth/login")
def login_user(request: LoginRequest):
    token_url = f"{KEYCLOAK_URL}/realms/{KEYCLOAK_TARGET_REALM}/protocol/openid-connect/token"

    kc_response = requests.post(
        token_url,
        data={
            "client_id": KEYCLOAK_TEST_CLIENT_ID,
            "grant_type": "password",
            "username": request.username,
            "password": request.password,
            "scope": "openid",
        },
        timeout=10,
    )

    if kc_response.status_code != 200:
        return JSONResponse(
            status_code=401,
            content={
                "message": "Login failed",
                "keycloak_status": kc_response.status_code,
                "keycloak_response": kc_response.text,
            },
        )

    token_data = kc_response.json()

    response = JSONResponse(
        content={
            "message": "Login successful",
            "token_type": token_data.get("token_type"),
            "expires_in": token_data.get("expires_in"),
        }
    )

    response.set_cookie(
        key="access_token",
        value=token_data["access_token"],
        httponly=True,
        samesite="lax",
        secure=False,
        max_age=token_data.get("expires_in", 300),
    )

    response.set_cookie(
        key="refresh_token",
        value=token_data["refresh_token"],
        httponly=True,
        samesite="lax",
        secure=False,
        max_age=token_data.get("refresh_expires_in", 1800),
    )

    return response


@app.get("/auth/me")
def current_user(request: Request):
    access_token = request.cookies.get("access_token")

    if not access_token:
        return JSONResponse(
            status_code=401,
            content={"message": "Not logged in"},
        )

    userinfo_url = f"{KEYCLOAK_URL}/realms/{KEYCLOAK_TARGET_REALM}/protocol/openid-connect/userinfo"

    kc_response = requests.get(
        userinfo_url,
        headers={"Authorization": f"Bearer {access_token}"},
        timeout=10,
    )

    if kc_response.status_code != 200:
        return JSONResponse(
            status_code=401,
            content={
                "message": "Invalid or expired session",
                "keycloak_status": kc_response.status_code,
                "keycloak_response": kc_response.text,
            },
        )

    return {
        "message": "Logged in",
        "user": kc_response.json(),
    }


@app.post("/auth/logout")
def logout_user(request: Request):
    refresh_token = request.cookies.get("refresh_token")

    if refresh_token:
        logout_url = f"{KEYCLOAK_URL}/realms/{KEYCLOAK_TARGET_REALM}/protocol/openid-connect/logout"

        try:
            requests.post(
                logout_url,
                data={
                    "client_id": KEYCLOAK_TEST_CLIENT_ID,
                    "refresh_token": refresh_token,
                },
                timeout=10,
            )
        except Exception:
            pass

    response = JSONResponse(content={"message": "Logged out"})
    response.delete_cookie("access_token")
    response.delete_cookie("refresh_token")

    return response
