from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import requests
import consul
import json
import time
from circuitbreaker import circuit
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from fastapi.responses import Response
from confluent_kafka import Producer
from consul import Consul
from kafka import KafkaProducer, KafkaConsumer
from kafka.errors import NoBrokersAvailable
from kafka.admin import KafkaAdminClient, NewTopic
import logging
from contextlib import asynccontextmanager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

REQUEST_COUNT = Counter('requests_total', 'Total HTTP Requests', ['method', 'endpoint', 'status_code'])
REQUEST_LATENCY = Histogram('request_latency_seconds', 'Request latency', ['method', 'endpoint'])

kafka_config = {'bootstrap.servers': 'kafka:9092'}
kafka_producer = Producer(kafka_config)

class UserCreate(BaseModel):
    username: str
    password: str

class UserLogin(BaseModel):
    username: str
    password: str

class PostCreate(BaseModel):
    text: str
    user_id: int

def wait_for_consul():
    for _ in range(30):
        try:
            consul_client = Consul(host='consul', port=8500)
            consul_client.agent.self()
            return True
        except:
            time.sleep(2)
    return False

def wait_for_kafka():
    bootstrap = 'kafka:9092'
    for _ in range(30):
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=[bootstrap],
                request_timeout_ms=10000,
                session_timeout_ms=10000,
                retry_backoff_ms=500
            )
            consumer.topics()
            consumer.close()
            create_kafka_topics(bootstrap)
            if test_kafka_connection(bootstrap):
                return True
        except:
            time.sleep(3)
    return False

def create_kafka_topics(bootstrap_servers):
    try:
        admin = KafkaAdminClient(bootstrap_servers=[bootstrap_servers], client_id='soa_gateway')
        topics = [
            NewTopic(name="user-events", num_partitions=1, replication_factor=1),
            NewTopic(name="post-events", num_partitions=1, replication_factor=1),
            NewTopic(name="service-logs", num_partitions=1, replication_factor=1)
        ]
        admin.create_topics(topics)
    except:
        pass

def test_kafka_connection(bootstrap_servers):
    try:
        producer = KafkaProducer(
            bootstrap_servers=[bootstrap_servers],
            value_serializer=lambda v: str(v).encode()
        )
        future = producer.send("health-check", {"ok": True})
        producer.flush()
        future.get(timeout=10)
        producer.close()
        return True
    except:
        return False

@asynccontextmanager
async def lifespan(app: FastAPI):
    wait_for_consul()
    wait_for_kafka()
    yield

app = FastAPI(title="API Gateway", lifespan=lifespan)
consul_client = consul.Consul(host='consul', port=8500)

def get_service_url(service: str):
    try:
        _, services = consul_client.catalog.service(service)
        if services:
            s = services[0]
            return f"http://{s['ServiceAddress']}:{s['ServicePort']}"
    except:
        return None
    return None

@circuit(failure_threshold=5, expected_exception=HTTPException)
def call_service(service, method, endpoint, **kwargs):
    start = time.time()
    url_base = get_service_url(service)
    if not url_base:
        raise HTTPException(status_code=503, detail=f"{service} indisponivel")

    url = f"{url_base}{endpoint}"

    try:
        if method == 'GET':
            r = requests.get(url, **kwargs)
        elif method == 'POST':
            r = requests.post(url, **kwargs)
        elif method == 'PUT':
            r = requests.put(url, **kwargs)
        elif method == 'DELETE':
            r = requests.delete(url, **kwargs)
        else:
            raise HTTPException(status_code=400, detail="Metodo nao suportado")

        REQUEST_COUNT.labels(method=method, endpoint=endpoint, status_code=r.status_code).inc()
        REQUEST_LATENCY.labels(method=method, endpoint=endpoint).observe(time.time() - start)

        return r
    except:
        raise HTTPException(status_code=503, detail=f"Erro chamando {service}")

def kafka_delivery_report(err, msg):
    if err:
        logger.error(f"Erro ao enviar mensagem: {err}")

@app.post("/usuarios/registrar")
async def registrar_usuario(user: UserCreate):
    r = call_service("usuarios-service", "POST", "/usuarios/registrar", json=user.dict())
    if r.status_code == 201:
        kafka_producer.produce(
            "user-events",
            key=user.username,
            value=json.dumps({"event": "USER_REGISTERED", "username": user.username}),
            callback=kafka_delivery_report
        )
        kafka_producer.poll(0)
    return r.json(), r.status_code

@app.post("/usuarios/login")
async def login_usuario(login: UserLogin):
    r = call_service("usuarios-service", "POST", "/usuarios/login", json=login.dict())
    return r.json(), r.status_code

@app.get("/usuarios/{user_id}")
async def get_usuario(user_id: int):
    r = call_service("usuarios-service", "GET", f"/usuarios/{user_id}")
    return r.json(), r.status_code

@app.post("/posts")
async def criar_post(post: PostCreate):
    r = call_service("posts-service", "POST", "/posts", json=post.dict())
    if r.status_code == 201:
        kafka_producer.produce(
            "post-events",
            key=str(post.user_id),
            value=json.dumps({"event": "POST_CREATED", "user_id": post.user_id}),
            callback=kafka_delivery_report
        )
        kafka_producer.poll(0)
    return r.json(), r.status_code

@app.get("/posts")
async def listar_posts():
    r = call_service("posts-service", "GET", "/posts")
    return r.json(), r.status_code

@app.get("/posts/{post_id}")
async def get_post(post_id: int):
    r = call_service("posts-service", "GET", f"/posts/{post_id}")
    return r.json(), r.status_code

@app.get("/usuarios/{user_id}/posts")
async def get_posts_usuario(user_id: int):
    r = call_service("posts-service", "GET", f"/posts/usuario/{user_id}")
    return r.json(), r.status_code

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

@app.get("/health")
async def health():
    return {"status": "healthy"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
