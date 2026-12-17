"""
CNC302 Лаб 7 — GraphQL давхарга (өөрсдийн REGISTRY + InfluxDB 3 дээр)

Хоёр эх сурвалжийг нэг схемд нэгтгэнэ:
  1. `registry` (Лаб 2, FastAPI, :8090) — төхөөрөмж, firmware, OTA тараалт
  2. `influxdb` (:8181, SQL)            — цаг цувааны хэмжилт

ThingsBoard энд БАЙХГҮЙ. Шалтгаан нь зөвхөн санах ой биш (Pi 3B-д 1 GB):
худалдааны платформ нь provisioning ба API-г хар хайрцаг болгодог. Бид
Лаб 2-т бүртгэлээ өөрсдөө бичсэн тул одоо түүн дээр GraphQL давхарга
барихад юу ч нуугдахгүй. (ThingsBoard-ыг харьцуулах хүсвэл сонголтот
overlay: `docker compose -f docker-compose.yml -f docker-compose.tb.yml
--profile tb up -d`. Энэ кодод ХЭРЭГГҮЙ.)

Гурван давхарга:
  1. REST клиент      — registry, InfluxDB рүү хандана
  2. GraphQL схем     — нэг хүсэлтээр олон эх сурвалжаас өгөгдөл нэгтгэнэ
  3. Эрхийн шалгалт   — OIDC токен + RBAC үүрэг

  http://<laptop>:8000/graphql   — GraphiQL тоглоомын талбар
  http://<laptop>:8000/health    — эрүүл мэндийн шалгалт

⚠ Байршил: энэ үйлчилгээ ҮҮЛНИЙ давхаргад (зөөврийн компьютер) ажиллана.
  Pi 3B нь зөвхөн ирмэгийн үүрэгтэй.

⚠ ОЮУТНЫ ДААЛГАВАР: `# TODO(оюутан)` гэсэн хэсгүүдийг бөглөнө.
⚠ Энэ файлд ХОЁР САНААТАЙ ЭМЗЭГ БАЙДАЛ бий. Тэмдэглэгээг нь хайж ол.
"""
from __future__ import annotations

import os
import time
import asyncio
import json
import threading
from dataclasses import dataclass
from typing import Optional

import httpx
import strawberry
from fastapi import Depends, FastAPI, Header, HTTPException, WebSocket, WebSocketDisconnect
from strawberry.fastapi import GraphQLRouter

import paho.mqtt.client as mqtt

# Хостоос: http://localhost:8090 / compose сүлжээн дотроос: http://registry:8090
REGISTRY_URL = os.environ.get("REGISTRY_URL", "http://localhost:8090")
INFLUX_URL = os.environ.get("INFLUX_URL", "http://localhost:8181")
INFLUX_TOKEN  = os.environ.get("INFLUX_TOKEN","")
INFLUX_DB = os.environ.get("INFLUX_DB", "cnc302")
OIDC_ISSUER = os.environ.get("OIDC_ISSUER", "http://dex:5556/dex")

# UNS-ийн байрлал — тушаалын сэдэв үүсгэхэд хэрэгтэй (Лаб 3)
SITE = os.environ.get("SITE", "shutis")
AREA = os.environ.get("AREA", "mhts")
LINE = os.environ.get("LINE", "lab")

# ─────────────────────────── RBAC ───────────────────────────
# Үүрэг → зөвшөөрөгдсөн үйлдлүүд. Лаб 7-д үүнийг өргөтгөнө.
ROLES: dict[str, set[str]] = {
    "viewer": {"device:read", "telemetry:read"},
    "operator": {"device:read", "telemetry:read", "device:command"},
    "admin": {"device:read", "telemetry:read", "device:command",
              "device:write", "device:delete"},
}


@dataclass
class Principal:
    """Хүсэлт гаргаж буй этгээд."""
    subject: str
    roles: list[str]
    tenant: str = "default"

    @property
    def permissions(self) -> set[str]:
        out: set[str] = set()
        for r in self.roles:
            out |= ROLES.get(r, set())
        return out

    def require(self, perm: str) -> None:
        if perm not in self.permissions:
            raise PermissionError(
                f"'{perm}' эрх байхгүй. Таны үүрэг: {self.roles}")


# Zero Trust: токенгүй хүсэлт НЭГ Ч үүрэггүй. `whoami` л ажиллана,
# өгдлийн талбар бүр татгалзана.
ANONYMOUS = Principal(subject="anonymous", roles=[])


from jose import JWTError, jwt

_JWKS = None
_JWKS_AT = 0.0

def _jwks(force: bool = False) -> dict:
    """JWKS түлхүүрийг Discovery-гээс авч 5 минут кэшлэнэ."""
    global _JWKS, _JWKS_AT

    if force or _JWKS is None or time.time() - _JWKS_AT > 300:
        conf = httpx.get(
            f"{OIDC_ISSUER}/.well-known/openid-configuration",
            timeout=10
        ).json()

        _JWKS = httpx.get(
            conf["jwks_uri"], timeout=10
        ).json()

        _JWKS_AT = time.time()

    return _JWKS


_VERIFY = dict(
    algorithms=["RS256"],
    audience="cnc302",
    issuer=OIDC_ISSUER,
    options={
        "require_exp": True,
        "require_iss": True,
        "require_aud": True,
        "verify_at_hash": False,
    },
)


def decode_token(token: str) -> Principal:
    try:
        claims = jwt.decode(token, _jwks(), **_VERIFY)
    except JWTError:
        # JWKS түлхүүр шинэчлэгдсэн байж болох тул нэг удаа дахин татна.
        claims = jwt.decode(token, _jwks(force=True), **_VERIFY)

    roles = claims.get("groups") or claims.get("roles")

    if not roles:
        email = claims.get("email", "").lower()

        email_roles = {
            "admin@cnc302.mn": "admin",
            "operator@cnc302.mn": "operator",
            "viewer@cnc302.mn": "viewer",
        }

        roles = [email_roles.get(email, "viewer")]

    if isinstance(roles, str):
        roles = [roles]

    return Principal(
        subject=claims.get("sub", "unknown"),
        roles=list(roles),
        tenant=claims.get("tenant", "default"),
    )
async def get_principal(authorization: Optional[str] = Header(None)) -> Principal:
    if not authorization:
        return ANONYMOUS
    if not authorization.lower().startswith("bearer "):
        raise HTTPException(401, "Bearer токен шаардлагатай")
    try:
        return decode_token(authorization.split(" ", 1)[1])
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(401, f"Токен буруу: {exc}") from exc


# ─────────────────────── Registry клиент (Лаб 2) ───────────────────────

class RegistryClient:
    """
    Лаб 2-ын бүртгэлийн REST клиент. Токен, session хэрэггүй — энэ бол
    лабораторийн энгийн байдал бөгөөд Лаб 7-ын шүүмжлэлийн сэдэв:
    дотоод үйлчилгээ хоорондын танилт БАЙХГҮЙ (Zero Trust зөрчсөн).
    """

    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")

    async def get(self, path: str, **params):
        async with httpx.AsyncClient(timeout=15) as c:
            r = await c.get(f"{self.base}{path}", params=params)
            r.raise_for_status()
            return r.json()


registry = RegistryClient(REGISTRY_URL)


async def influx_sql(q: str) -> list[dict]:
    headers = {"Authorization": f"Bearer {INFLUX_TOKEN}"}
    async with httpx.AsyncClient(timeout=30) as c:
        r = await c.post(
            f"{INFLUX_URL}/api/v3/query_sql",
            headers=headers,
            json={"db": INFLUX_DB, "q": q, "format": "json"}
        )
        r.raise_for_status()
        return r.json()

# ─────────────────────────── GraphQL схем ───────────────────────────

@strawberry.type
class Reading:
    time: str
    device: str
    temperature: Optional[float] = None
    humidity: Optional[float] = None
    vibration_rms: Optional[float] = None


@strawberry.type
class Firmware:
    id: str
    version: str
    size: int
    sha256: str


@strawberry.type
class Device:
    id: str
    name: str
    type: str
    label: Optional[str] = None
    state: Optional[str] = None          # provisioned | active | revoked
    fw_version: Optional[str] = None
    last_seen: Optional[int] = None

    @strawberry.field
    async def readings(self, info: strawberry.Info, limit: int = 20) -> list[Reading]:
        """
        Энэ бол GraphQL-ийн гол давуу тал: клиент нэг хүсэлтээр
        төхөөрөмж + түүний хэмжилтийг зэрэг авна. REST дээр 1 + N хүсэлт.
        """
        p: Principal = info.context["principal"]
        p.require("telemetry:read")
        rows = await influx_sql(
            f"SELECT time, device, temperature, humidity, vibration_rms "
            f"FROM telemetry WHERE device = '{self.name}' "
            f"ORDER BY time DESC LIMIT {min(limit, 500)}")
        return [Reading(time=str(r.get("time")), device=str(r.get("device")),
                        temperature=r.get("temperature"),
                        humidity=r.get("humidity"),
                        vibration_rms=r.get("vibration_rms")) for r in rows]


def to_device(d: dict) -> Device:
    """registry-ийн JSON мөрийг GraphQL төрөл рүү."""
    return Device(id=str(d.get("id", "")), name=str(d.get("id", "")),
                  type=str(d.get("label") or "device"),
                  label=d.get("label"), state=d.get("state"),
                  fw_version=d.get("fw_version"), last_seen=d.get("last_seen"))


@strawberry.type
class DeviceStats:
    device: str
    hours: int
    avg_temperature: Optional[float]
    max_temperature: Optional[float]
    min_temperature: Optional[float]
    sample_count: int


@strawberry.type
class Query:
    @strawberry.field
    async def whoami(self, info: strawberry.Info) -> str:
        p: Principal = info.context["principal"]
        return (f"subject={p.subject} roles={','.join(p.roles)} "
                f"tenant={p.tenant} perms={','.join(sorted(p.permissions))}")

    @strawberry.field
    async def devices(self, info: strawberry.Info, limit: int = 50,
                      state: Optional[str] = None) -> list[Device]:
        p: Principal = info.context["principal"]
        p.require("device:read")
        params = {"limit": min(limit, 200)}
        if state:
            params["state"] = state
        data = await registry.get("/devices", **params)
        return [to_device(d) for d in data.get("devices", [])]

    @strawberry.field
    async def device(self, info: strawberry.Info, name: str) -> Optional[Device]:
        p: Principal = info.context["principal"]
        p.require("device:read")
        try:
            data = await registry.get("/devices", limit=500)
        except httpx.HTTPError:
            return None
        # Шүүлтийг ЭНД хийж байгаа нь санамсаргүй биш: бүртгэлийн ID-г
        # SQL/URL-д залгахгүй тул тарилгын гадаргуу багасна.
        for d in data.get("devices", []):
            if str(d.get("id")) == name:
                return to_device(d)
        return None

    @strawberry.field
    async def firmware(self, info: strawberry.Info) -> list[Firmware]:
        """Бүртгэлд байршуулсан firmware хувилбарууд (Лаб 2-ын OTA)."""
        p: Principal = info.context["principal"]
        p.require("device:read")
        data = await registry.get("/firmware")
        return [Firmware(id=str(f.get("id", "")), version=str(f.get("version", "")),
                         size=int(f.get("size", 0)), sha256=str(f.get("sha256", "")))
                for f in data.get("firmware", [])]

    @strawberry.field
    async def anomalies(self, info: strawberry.Info, hours: int = 24, limit: int = 100) -> list[Reading]:
        """Лаб 6-ийн ирмэгийн дүгнэлтээр илэрсэн гажлууд."""
        p: Principal = info.context["principal"]
        p.require("telemetry:read")
        rows = await influx_sql(
            f"SELECT time, device, temperature, vibration_rms FROM telemetry "
            f"WHERE vibration_rms > 1.5 "
            f"AND time > now() - INTERVAL '{int(hours)} hours' "
            f"ORDER BY time DESC LIMIT {min(limit, 500)}")
        return [Reading(time=str(r.get("time")), device=str(r.get("device")),
                        temperature=r.get("temperature"),
                        vibration_rms=r.get("vibration_rms")) for r in rows]

    @strawberry.field
    async def device_stats(
        self, info: strawberry.Info, device: str, hours: int
    ) -> DeviceStats:
        p: Principal = info.context["principal"]
        p.require("telemetry:read")

        if not 1 <= hours <= 8760:
            raise HTTPException(400, "hours нь 1-8760 хооронд байх ёстой")

        # SQL string literal дахь apostrophe-г escape хийнэ.
        safe_device = device.replace("'", "''")

        rows = await influx_sql(
            "SELECT "
            "AVG(temperature) AS avg_temperature, "
            "MAX(temperature) AS max_temperature, "
            "MIN(temperature) AS min_temperature, "
            "COUNT(temperature) AS sample_count "
            "FROM telemetry "
            f"WHERE device = '{safe_device}' "
            f"AND time > now() - INTERVAL '{hours} hours'"
        )

        row = rows[0] if rows else {}

        def as_float(value):
            return float(value) if value is not None else None

        return DeviceStats(
            device=device,
            hours=hours,
            avg_temperature=as_float(row.get("avg_temperature")),
            max_temperature=as_float(row.get("max_temperature")),
            min_temperature=as_float(row.get("min_temperature")),
            sample_count=int(row.get("sample_count") or 0),
        )



@strawberry.type
class Mutation:
    @strawberry.mutation
    async def send_command(self, info: strawberry.Info, device: str, command: str) -> str:
        p: Principal = info.context["principal"]
        p.require("device:command")     # ← viewer энд татгалзана
        # TODO(оюутан): тушаалыг UNS-ийн cmd сэдэв рүү нийтлэх.
        #   Топик: cnc302/{SITE}/{AREA}/{LINE}/{device}/cmd
        #   paho-mqtt-ээр EMQX (үүл) рүү нийтэлбэл гүүр Pi рүү дамжуулна.
        topic = f"cnc302/{SITE}/{AREA}/{LINE}/{device}/cmd"
        return (f"'{command}' тушаалыг {topic} руу илгээхээр хүлээн авлаа "
                f"(хэрэгжүүлээгүй — оюутны даалгавар)")


# ⚠ САНААТАЙ ЭМЗЭГ БАЙДАЛ (Лаб 7-д засна) #2:
#   introspection НЭЭЛТТЭЙ, асуулгын гүн/нийлмэл байдлын ХЯЗГААР БАЙХГҮЙ.
#   Нэг хүсэлтэд 200 давхар нэрлэсэн (alias) талбар бичээд серверийг
#   ачаалж болно — REST-д боломжгүй DoS вектор.
#   Засварын чиглэл (README 7.2): strawberry.extensions-ийн
#   MaxAliasesLimiter, MaxTokensLimiter, QueryDepthLimiter,
#   DisableIntrospection.
schema = strawberry.Schema(query=Query, mutation=Mutation)


async def context_getter(principal: Principal = Depends(get_principal)) -> dict:
    return {"principal": principal}


app = FastAPI(title="CNC302 GraphQL API", version="lab07")
app.include_router(GraphQLRouter(schema, context_getter=context_getter),
                   prefix="/graphql")


@app.get("/health")
async def health() -> dict:
    out = {"status": "ok", "checks": {}}
    async with httpx.AsyncClient(timeout=5) as c:
        for name, url in (("registry", f"{REGISTRY_URL}/health"),
                          ("influxdb", f"{INFLUX_URL}/health")):
            try:
                r = await c.get(url)
                out["checks"][name] = r.status_code
            except Exception as exc:  # noqa: BLE001
                out["checks"][name] = str(exc)
                out["status"] = "degraded"
    return out


@app.get("/rest/devices")
async def rest_devices(principal: Principal = Depends(get_principal),
                       limit: int = 50) -> dict:
    """
    REST-ийн адил төгсгөлийн цэг — GraphQL-тэй харьцуулах зорилготой.
    Анхаар: энэ нь ЗӨВХӨН төхөөрөмжийн жагсаалт буцаана. Хэмжилт авахын
    тулд клиент N нэмэлт хүсэлт хийх ёстой (1+N асуудал).
    """
    try:
        principal.require("device:read")
    except PermissionError as exc:
        raise HTTPException(403, str(exc)) from exc
    data = await registry.get("/devices", limit=min(limit, 200))
    return {"count": len(data.get("devices", [])),
            "devices": [{"id": d["id"], "name": d["id"],
                         "state": d.get("state")}
                        for d in data.get("devices", [])]}


# ───────────────────── MQTT → WebSocket (Lab 07) ─────────────────────

MQTT_HOST = os.environ.get("MQTT_HOST", "localhost")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_TOPIC = os.environ.get(
    "MQTT_TOPIC", "cnc302/shutis/mhts/lab/+/telemetry"
)


@app.websocket("/ws/telemetry")
async def websocket_telemetry(websocket: WebSocket):
    await websocket.accept()
    client = None

    try:
        # Эхний WebSocket мессежээр Bearer JWT авна.
        token = await asyncio.wait_for(websocket.receive_text(), timeout=10)
        if token.lower().startswith("bearer "):
            token = token.split(" ", 1)[1].strip()

        try:
            principal = decode_token(token)
            principal.require("telemetry:read")
        except Exception:
            await websocket.close(code=1008, reason="Authentication failed")
            return

        loop = asyncio.get_running_loop()
        messages: asyncio.Queue = asyncio.Queue(maxsize=100)
        connected = threading.Event()

        def enqueue(payload):
            if messages.full():
                return
            messages.put_nowait(payload)

        def on_connect(mqtt_client, userdata, flags, reason_code, properties):
            if reason_code == 0:
                mqtt_client.subscribe(MQTT_TOPIC, qos=0)
                connected.set()

        def on_message(mqtt_client, userdata, msg):
            try:
                payload = json.loads(msg.payload.decode("utf-8"))
                item = {"topic": msg.topic, "data": payload}
                loop.call_soon_threadsafe(enqueue, item)
            except (ValueError, UnicodeDecodeError, RuntimeError):
                pass

        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"lab07-ws-{os.getpid()}-{time.time_ns()}",
            protocol=mqtt.MQTTv5,
        )
        client.on_connect = on_connect
        client.on_message = on_message

        await asyncio.to_thread(client.connect, MQTT_HOST, MQTT_PORT, 30)
        client.loop_start()

        if not await asyncio.to_thread(connected.wait, 10):
            await websocket.close(code=1011, reason="MQTT connection failed")
            return

        await websocket.send_json({"type": "ready", "topic": MQTT_TOPIC})

        while True:
            item = await messages.get()
            await websocket.send_json(item)

    except asyncio.TimeoutError:
        await websocket.close(code=1008, reason="JWT timeout")
    except WebSocketDisconnect:
        pass
    except Exception:
        try:
            await websocket.close(code=1011, reason="WebSocket error")
        except Exception:
            pass
    finally:
        if client is not None:
            try:
                client.disconnect()
                client.loop_stop()
            except Exception:
                pass

