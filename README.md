# Keycloak Sync POC

This repository is a Proof of Concept for integrating an application user database with Keycloak, Kafka, Kafka Connect, and PostgreSQL.

The POC covers two main workflows:

1. **User Sync Flow**
   Register users in the application database and synchronize them to Keycloak without using the Keycloak UI.

2. **Audit Event Logging Flow**
   Capture Keycloak authentication events such as login/logout/register and stream them into PostgreSQL using Kafka and Kafka Connect JDBC Sink.

---

## 1. High-Level Architecture

```text
                      ┌──────────────────────┐
                      │      Web / API       │
                      │ http://localhost:8000│
                      └──────────┬───────────┘
                                 │
                                 v
                      ┌──────────────────────┐
                      │     sync-service     │
                      │ FastAPI backend      │
                      └──────────┬───────────┘
                                 │
          ┌──────────────────────┼──────────────────────┐
          │                      │                      │
          v                      v                      v
┌──────────────────┐   ┌──────────────────┐   ┌───────────────────┐
│ app-db.app_users │   │ user_sync_outbox │   │ Keycloak Admin API│
└──────────────────┘   └──────────────────┘   └─────────┬─────────┘
                                                        │
                                                        v
                                             ┌──────────────────────┐
                                             │      Keycloak        │
                                             │ Identity Provider    │
                                             └──────────┬───────────┘
                                                        │
                                                        v
                                             ┌──────────────────────┐
                                             │    keycloak-db       │
                                             │ Keycloak internal DB │
                                             └──────────────────────┘
```

Authentication audit events flow:

```text
User Login / Logout / Register
          |
          v
      Keycloak
          |
          v
Keycloak Event Listener SPI
          |
          v
Kafka topic: keycloak.auth.events
          |
          v
Kafka Connect JDBC Sink
          |
          v
PostgreSQL table: app-db.event_logs
```

---

## 2. What This POC Solves

This POC demonstrates how to:

* Register users without opening the Keycloak UI.
* Store application users in the application database.
* Synchronize application users to Keycloak using Keycloak Admin API.
* Keep Keycloak responsible for authentication, password hashing, tokens, roles, and sessions.
* Keep the application database responsible for business user data.
* Stream Keycloak authentication events into Kafka.
* Use Kafka Connect JDBC Sink to persist audit events into PostgreSQL.
* Avoid writing directly into Keycloak database tables.

---

## 3. Repository Structure

```text
keycloak-sync-poc/
│
├── docker-compose.yml
│
├── sync-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── main.py
│
├── kafka-connect/
│   └── Dockerfile
│
├── keycloak/
│   └── Dockerfile
│
├── keycloak-kafka-listener/
│   ├── pom.xml
│   └── src/
│       └── main/
│           ├── java/
│           │   └── com/roots/keycloak/events/
│           │       ├── KafkaEventListenerProvider.java
│           │       └── KafkaEventListenerProviderFactory.java
│           └── resources/
│               └── META-INF/services/
│                   └── org.keycloak.events.EventListenerProviderFactory
│
├── jdbc-sink-event-logs.json
│
└── README.md
```

---

## 4. Main Components

### 4.1 `sync-service`

Location:

```text
sync-service/
```

This is a small FastAPI service used for the POC.

It provides:

* Simple web page.
* User registration endpoint.
* Login endpoint.
* Logout endpoint.
* User sync status endpoint.
* Background worker that syncs users from `app-db` to Keycloak.

Main file:

```text
sync-service/main.py
```

Important APIs:

```http
GET  /
POST /users/register
GET  /users
GET  /users/{user_id}/sync-status
POST /auth/login
GET  /auth/me
POST /auth/logout
```

In a production system, this service would be replaced by the real application backend or user-management service.

---

### 4.2 `app-db`

Container:

```text
keycloak-sync-poc-app-db-1
```

This is the application database.

It stores application-side data such as:

```text
app_users
user_sync_outbox
event_logs
```

Tables:

#### `app_users`

Stores users from the application/business perspective.

Example columns:

```text
id
keycloak_user_id
username
email
first_name
last_name
role_name
status
created_at
updated_at
```

This table answers questions like:

```text
Who is this user in our system?
What is the user's application status?
What Keycloak user is this application user linked to?
```

#### `user_sync_outbox`

Stores pending sync events.

Example events:

```text
USER_CREATED
```

Example statuses:

```text
PENDING
PROCESSING
SYNCED
FAILED
```

This table exists to make user synchronization reliable.

If Keycloak is down when a user is registered, the user is still saved in `app_users`, and the sync event remains in `user_sync_outbox` until the sync worker retries successfully.

#### `event_logs`

Stores authentication audit events coming from Keycloak through Kafka.

Example events:

```text
LOGIN
LOGOUT
REGISTER
LOGIN_ERROR
```

This table is populated by:

```text
Kafka → Kafka Connect JDBC Sink → PostgreSQL
```

---

### 4.3 `keycloak`

Container:

```text
keycloak-sync-poc-keycloak-1
```

Keycloak is the Identity Provider.

It is responsible for:

* Authentication.
* Login.
* Logout.
* Password hashing.
* Access tokens.
* Refresh tokens.
* Realm management.
* Clients.
* Roles.
* Sessions.
* Authentication flows.

Important URL:

```text
http://localhost:8080
```

Admin credentials used in this POC:

```text
username: admin
password: admin
```

Target realm:

```text
business-platform
```

Test client:

```text
sync-test-client
```

---

### 4.4 `keycloak-db`

Container:

```text
keycloak-sync-poc-keycloak-db-1
```

This is Keycloak's internal PostgreSQL database.

It stores:

```text
realms
clients
users
credentials
password hashes
roles
groups
sessions
authentication flows
```

Important rule:

```text
Do not insert, update, or delete records manually in keycloak-db.
```

Keycloak owns this database.
The application should interact with Keycloak through the Keycloak Admin API, not through direct SQL writes.

---

### 4.5 `kafka`

Container:

```text
keycloak-sync-poc-kafka
```

Kafka is the event broker.

It receives authentication events from the Keycloak Event Listener SPI.

Important topic:

```text
keycloak.auth.events
```

Dead-letter topic:

```text
dlq.keycloak.auth.events
```

Kafka is used here because it provides a durable event stream between Keycloak and the database sink.

If PostgreSQL is temporarily unavailable, Kafka can still keep the events, and Kafka Connect can retry later.

---

### 4.6 `kafka-connect`

Container:

```text
keycloak-sync-poc-kafka-connect
```

Kafka Connect is a service that runs connectors.

In this POC, it runs:

```text
postgres-event-logs-sink
```

This connector reads from Kafka topic:

```text
keycloak.auth.events
```

And writes into PostgreSQL table:

```text
event_logs
```

Connector config file:

```text
jdbc-sink-event-logs.json
```

---

### 4.7 `Kafka Connect JDBC Sink`

This connector writes Kafka messages into PostgreSQL.

Config file:

```text
jdbc-sink-event-logs.json
```

Important configuration:

```json
{
  "topics": "keycloak.auth.events",
  "table.name.format": "event_logs",
  "insert.mode": "upsert",
  "pk.mode": "record_value",
  "pk.fields": "event_id"
}
```

Why `upsert`?

Kafka Connect usually provides at-least-once delivery.
That means the same event can be delivered more than once in retry scenarios.

Using:

```text
event_id PRIMARY KEY
```

and:

```text
insert.mode = upsert
```

prevents duplicate event rows.

---

### 4.8 `keycloak-kafka-listener`

Location:

```text
keycloak-kafka-listener/
```

This is a custom Keycloak Event Listener SPI.

It listens to Keycloak events and publishes them to Kafka.

Important classes:

```text
KafkaEventListenerProvider.java
KafkaEventListenerProviderFactory.java
```

Service registration file:

```text
META-INF/services/org.keycloak.events.EventListenerProviderFactory
```

Provider name:

```text
kafka-audit
```

The listener captures events such as:

```text
LOGIN
LOGOUT
REGISTER
LOGIN_ERROR
```

And publishes them to Kafka topic:

```text
keycloak.auth.events
```

---

### 4.9 `keycloak/Dockerfile`

This builds a custom Keycloak image.

It starts from Keycloak 26.6.4 and copies the custom listener JAR into:

```text
/opt/keycloak/providers/
```

Then it runs:

```text
kc.sh build
```

This makes Keycloak load the custom provider.

---

## 5. Why We Have Two Databases

There are two PostgreSQL databases in this POC:

```text
app-db
keycloak-db
```

### `app-db`

Owned by the application.

Used for:

```text
business users
sync outbox
audit logs
application-specific data
```

### `keycloak-db`

Owned by Keycloak.

Used for:

```text
identity data
credentials
roles
realms
sessions
clients
tokens metadata
authentication configuration
```

The application should not directly write into `keycloak-db`.

---

## 6. Data Flow Details

### 6.1 Register User Flow

```text
User opens Web UI
        |
        v
POST /users/register
        |
        v
sync-service saves user in app-db.app_users
        |
        v
sync-service saves USER_CREATED event in app-db.user_sync_outbox
        |
        v
background worker reads pending outbox event
        |
        v
worker calls Keycloak Admin API
        |
        v
Keycloak creates the user
        |
        v
worker updates app_users.keycloak_user_id
        |
        v
outbox event status becomes SYNCED
```

This allows the application to keep its own user record while using Keycloak for authentication.

---

### 6.2 Login Flow

```text
User logs in from Web UI
        |
        v
sync-service sends credentials to Keycloak token endpoint
        |
        v
Keycloak validates credentials
        |
        v
Keycloak returns access token and refresh token
        |
        v
sync-service stores tokens in HTTP-only cookies
```

POC login URL:

```text
http://localhost:8000
```

---

### 6.3 Logout Flow

```text
User clicks logout
        |
        v
sync-service calls Keycloak logout endpoint
        |
        v
sync-service clears cookies
```

---

### 6.4 Audit Event Flow

```text
User logs in / logs out / registers
        |
        v
Keycloak creates an internal event
        |
        v
Keycloak Event Listener SPI catches the event
        |
        v
SPI converts the event to Kafka Connect JSON format
        |
        v
SPI publishes the event to Kafka topic keycloak.auth.events
        |
        v
Kafka Connect JDBC Sink consumes the event
        |
        v
Kafka Connect writes the event into app-db.event_logs
```

---

## 7. Ports and URLs

| Service       | URL / Port              | Purpose                              |
| ------------- | ----------------------- | ------------------------------------ |
| sync-service  | `http://localhost:8000` | Web UI and app API                   |
| Keycloak      | `http://localhost:8080` | Keycloak Admin UI and OIDC endpoints |
| Kafka         | `localhost:9092`        | Kafka access from host               |
| Kafka Connect | `http://localhost:8083` | Kafka Connect REST API               |
| app-db        | `localhost:5433`        | PostgreSQL app database from host    |
| keycloak-db   | internal only           | Keycloak database                    |

---

## 8. How to Run

### 8.1 Start All Services

```bash
docker compose up -d --build
```

### 8.2 Check Running Containers

```bash
docker compose ps
```

Expected services:

```text
app-db
keycloak-db
keycloak
sync-service
kafka
kafka-connect
```

### 8.3 Check Logs

```bash
docker compose logs -f sync-service
```

```bash
docker compose logs -f keycloak
```

```bash
docker compose logs -f kafka-connect
```

---

## 9. How to Stop

### Stop containers without deleting data

```bash
docker compose down
```

### Stop containers and delete volumes/data

```bash
docker compose down -v
```

Use `down -v` only when you want to reset everything.

---

## 10. How to Open the UIs

### Application Web UI

```text
http://localhost:8000
```

This page provides:

```text
Register Account
Login
Check Current User
Logout
```

### Keycloak Admin UI

```text
http://localhost:8080
```

Credentials:

```text
username: admin
password: admin
```

Realm:

```text
business-platform
```

---

## 11. How to Register a User

Using the Web UI:

```text
http://localhost:8000
```

Or using curl:

```bash
curl -s -X POST "http://localhost:8000/users/register" \
  -H "Content-Type: application/json" \
  -d '{
    "username": "mandour_1",
    "email": "mandour_1@test.com",
    "password": "123456",
    "first_name": "Ahmed",
    "last_name": "Mandour",
    "role": "user"
  }' | python3 -m json.tool
```

Check users:

```bash
curl -s "http://localhost:8000/users" | python3 -m json.tool
```

Check sync status:

```bash
curl -s "http://localhost:8000/users/<USER_ID>/sync-status" | python3 -m json.tool
```

---

## 12. How to Login

Using the Web UI:

```text
http://localhost:8000
```

Or using curl directly against Keycloak:

```bash
curl -s -X POST "http://localhost:8080/realms/business-platform/protocol/openid-connect/token" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "client_id=sync-test-client" \
  -d "grant_type=password" \
  -d "username=mandour_1" \
  -d "password=123456" | python3 -m json.tool
```

If login succeeds, Keycloak returns an access token.

---

## 13. How to Check Application Database

List tables:

```bash
docker compose exec app-db psql -U app -d appdb -c "\dt"
```

Check application users:

```bash
docker compose exec app-db psql -U app -d appdb -c \
"SELECT id, username, email, status, keycloak_user_id FROM app_users;"
```

Check sync outbox:

```bash
docker compose exec app-db psql -U app -d appdb -c \
"SELECT event_type, status, retry_count, last_error FROM user_sync_outbox;"
```

Check audit event logs:

```bash
docker compose exec app-db psql -U app -d appdb -c \
"SELECT event_id, event_type, realm_id, client_id, user_id, source_service, created_at FROM event_logs ORDER BY created_at DESC LIMIT 20;"
```

---

## 14. How to Check Keycloak Database

Read-only inspection:

```bash
docker compose exec keycloak-db psql -U keycloak -d keycloak
```

List Keycloak users:

```bash
docker compose exec keycloak-db psql -U keycloak -d keycloak -c \
"SELECT id, username, email, enabled, email_verified FROM user_entity;"
```

Do not manually modify Keycloak database rows.

---

## 15. Kafka Commands

List topics:

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --list
```

Expected topics:

```text
keycloak.auth.events
dlq.keycloak.auth.events
_connect-configs
_connect-offsets
_connect-status
__consumer_offsets
```

Create topic if missing:

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create \
  --if-not-exists \
  --topic keycloak.auth.events \
  --partitions 1 \
  --replication-factor 1
```

Create DLQ topic if missing:

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create \
  --if-not-exists \
  --topic dlq.keycloak.auth.events \
  --partitions 1 \
  --replication-factor 1
```

---

## 16. Kafka Connect Commands

List connectors:

```bash
curl -s http://localhost:8083/connectors | python3 -m json.tool
```

Check JDBC Sink status:

```bash
curl -s http://localhost:8083/connectors/postgres-event-logs-sink/status | python3 -m json.tool
```

Restart failed connector tasks:

```bash
curl -s -X POST "http://localhost:8083/connectors/postgres-event-logs-sink/restart?includeTasks=true&onlyFailed=true"
```

Register the JDBC Sink connector:

```bash
curl -s -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @jdbc-sink-event-logs.json | python3 -m json.tool
```

---

## 17. Manual Kafka to PostgreSQL Test

This test verifies:

```text
Kafka → Kafka Connect JDBC Sink → PostgreSQL
```

Send a test message to Kafka:

```bash
docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:29092 \
  --topic keycloak.auth.events <<'EOF'
{"schema":{"type":"struct","fields":[{"type":"string","optional":false,"field":"event_id"},{"type":"string","optional":false,"field":"event_type"},{"type":"string","optional":true,"field":"realm_id"},{"type":"string","optional":true,"field":"client_id"},{"type":"string","optional":true,"field":"user_id"},{"type":"string","optional":true,"field":"session_id"},{"type":"string","optional":true,"field":"ip_address"},{"type":"string","optional":true,"field":"error"},{"type":"string","optional":true,"field":"details_json"},{"type":"int64","optional":true,"field":"event_time_ms"},{"type":"string","optional":false,"field":"source_service"}],"optional":false,"name":"keycloak_auth_event"},"payload":{"event_id":"manual-test-001","event_type":"LOGIN","realm_id":"business-platform","client_id":"sync-test-client","user_id":"test-user-id","session_id":"test-session-id","ip_address":"127.0.0.1","error":null,"details_json":"{\"test\":true}","event_time_ms":1781600000000,"source_service":"keycloak"}}
EOF
```

Check PostgreSQL:

```bash
docker compose exec app-db psql -U app -d appdb -c \
"SELECT event_id, event_type, realm_id, client_id, user_id, source_service FROM event_logs;"
```

Expected result:

```text
manual-test-001 | LOGIN | business-platform | sync-test-client | test-user-id | keycloak
```

---

## 18. Build Keycloak Event Listener SPI

The custom SPI is located in:

```text
keycloak-kafka-listener/
```

Build it using Docker Maven:

```bash
docker run --rm \
  -v "$PWD/keycloak-kafka-listener":/app \
  -v "$HOME/.m2":/root/.m2 \
  -w /app \
  maven:3.9-eclipse-temurin-17 \
  mvn -DskipTests package
```

Expected output:

```text
BUILD SUCCESS
```

Generated JAR:

```text
keycloak-kafka-listener/target/keycloak-kafka-listener.jar
```

The Maven container is only a temporary build container. It is not part of the running system.

---

## 19. Enable Keycloak Kafka Audit Listener

After the custom Keycloak image is built and running, enable the listener on the realm.

Get admin token:

```bash
export ADMIN_TOKEN=$(curl -s -X POST "http://localhost:8080/realms/master/protocol/openid-connect/token" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "username=admin" \
  -d "password=admin" \
  -d "grant_type=password" \
  -d "client_id=admin-cli" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")
```

Get realm config:

```bash
curl -s "http://localhost:8080/admin/realms/business-platform" \
  -H "Authorization: Bearer $ADMIN_TOKEN" > realm.json
```

Update realm config:

```bash
python3 <<'PY'
import json

with open("realm.json", "r") as f:
    realm = json.load(f)

listeners = set(realm.get("eventsListeners") or [])
listeners.add("jboss-logging")
listeners.add("kafka-audit")

realm["eventsEnabled"] = True
realm["eventsListeners"] = list(listeners)
realm["enabledEventTypes"] = ["LOGIN", "LOGOUT", "REGISTER", "LOGIN_ERROR"]

with open("realm-updated.json", "w") as f:
    json.dump(realm, f)
PY
```

Apply update:

```bash
curl -i -X PUT "http://localhost:8080/admin/realms/business-platform" \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  --data-binary @realm-updated.json
```

Expected result:

```text
HTTP/1.1 204 No Content
```

---

## 20. Verify Full Audit Flow

After enabling `kafka-audit`, run a login test from:

```text
http://localhost:8000
```

Then check Keycloak logs:

```bash
docker compose logs keycloak | grep "Published Keycloak event"
```

Expected log:

```text
Published Keycloak event to Kafka: LOGIN
```

Then check PostgreSQL:

```bash
docker compose exec app-db psql -U app -d appdb -c \
"SELECT event_id, event_type, realm_id, client_id, user_id, ip_address, source_service, created_at FROM event_logs ORDER BY created_at DESC LIMIT 20;"
```

Expected result:

```text
LOGIN event written into event_logs
```

Full flow:

```text
Keycloak → Kafka → Kafka Connect JDBC Sink → PostgreSQL
```

---

## 21. Common Issues

### 21.1 Kafka Connect task failed because of DLQ replication factor

Error:

```text
InvalidReplicationFactorException:
target replication factor of 3 cannot be reached because only 1 broker is registered
```

Cause:

```text
Kafka Connect tried to create DLQ topic with replication factor 3,
but this POC uses only one Kafka broker.
```

Fix:

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 \
  --create \
  --if-not-exists \
  --topic dlq.keycloak.auth.events \
  --partitions 1 \
  --replication-factor 1
```

Restart connector task:

```bash
curl -s -X POST "http://localhost:8083/connectors/postgres-event-logs-sink/restart?includeTasks=true&onlyFailed=true"
```

---

### 21.2 `jq` not installed

Use:

```bash
python3 -m json.tool
```

Instead of:

```bash
jq
```

Example:

```bash
curl -s http://localhost:8083/connectors | python3 -m json.tool
```

---

### 21.3 User already exists

If registration returns:

```json
{
  "detail": "username or email already exists"
}
```

It means the user was already inserted into `app_users`.

Check users:

```bash
curl -s "http://localhost:8000/users" | python3 -m json.tool
```

Or create another username/email.

---

### 21.4 Maven container looks stuck

If Maven is running with `-q`, it may not print logs.

Check running container:

```bash
docker ps | grep maven
```

Build without quiet mode:

```bash
docker run --rm -it \
  -v "$PWD/keycloak-kafka-listener":/app \
  -v "$HOME/.m2":/root/.m2 \
  -w /app \
  maven:3.9-eclipse-temurin-17 \
  mvn -DskipTests package
```

---

## 22. What to Commit to Git

Commit:

```text
docker-compose.yml
sync-service/
kafka-connect/
keycloak/
keycloak-kafka-listener/pom.xml
keycloak-kafka-listener/src/
jdbc-sink-event-logs.json
README.md
```

Do not commit:

```text
keycloak-kafka-listener/target/
*.jar
*.log
.env
.m2/
database volumes
```

Recommended `.gitignore`:

```gitignore
keycloak-kafka-listener/target/
*.jar
*.log
.env
.m2/
```

---

## 23. Current POC Status Checklist

```text
[ ] Docker Compose starts all services
[ ] Application UI opens on http://localhost:8000
[ ] Keycloak UI opens on http://localhost:8080
[ ] app-db has app_users, user_sync_outbox, event_logs
[ ] Kafka has keycloak.auth.events topic
[ ] Kafka has dlq.keycloak.auth.events topic
[ ] Kafka Connect has postgres-event-logs-sink connector
[ ] Manual Kafka message appears in app-db.event_logs
[ ] Keycloak SPI JAR builds successfully
[ ] Custom Keycloak image includes keycloak-kafka-listener.jar
[ ] Realm has kafka-audit listener enabled
[ ] Login event from Keycloak appears in app-db.event_logs
```

---

## 24. Summary

This POC is composed of two main systems:

### User Sync System

```text
Application DB → Outbox → Sync Worker → Keycloak Admin API
```

### Audit Logging System

```text
Keycloak Event Listener SPI → Kafka → Kafka Connect JDBC Sink → PostgreSQL
```

The application database remains the business source for users, while Keycloak remains the identity provider.

Kafka is used as the event stream, and Kafka Connect JDBC Sink persists authentication events into PostgreSQL for audit and reporting.
