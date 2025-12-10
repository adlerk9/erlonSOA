from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import consul
import json
from typing import Dict, List
import logging
from prometheus_client import Counter, Histogram, generate_latest
from fastapi.responses import Response
from confluent_kafka import Consumer, Producer
import threading
import time
import asyncio
from contextlib import asynccontextmanager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

posts_db: Dict[int, dict] = {}
post_id_counter = 1

POST_CREATIONS = Counter('post_creations_total', 'Total post creations')
POST_VIEWS = Counter('post_views_total', 'Total post views')

kafka_config = {
    'bootstrap.servers': 'kafka:9092',
    'group.id': 'posts-service'
}

class PostCreate(BaseModel):
    text: str
    user_id: int

def register_service():
    try:
        consul_client = consul.Consul(host='consul', port=8500)
        
        services = consul_client.agent.services()
        if 'posts-service-1' in services:
            consul_client.agent.service.deregister('posts-service-1')
        
        consul_client.agent.service.register(
            'posts-service',
            service_id='posts-service-1',
            address='posts-service',
            port=8002,
            tags=['soa', 'posts', 'rest'],
            check=consul.Check.http(
                url=f'http://posts-service:8002/health',
                interval='10s',
                timeout='5s',
                deregister='30s'
            )
        )
    except:
        pass

def wait_for_consul():
    for _ in range(30):
        try:
            consul_client = consul.Consul(host='consul', port=8500)
            consul_client.agent.self()
            return True
        except:
            time.sleep(2)
    return False

def wait_for_kafka():
    bootstrap_servers = 'kafka:9092'
    for _ in range(30):
        try:
            from kafka import KafkaConsumer
            consumer = KafkaConsumer(
                bootstrap_servers=[bootstrap_servers],
                request_timeout_ms=10000
            )
            consumer.topics()
            consumer.close()
            return True
        except:
            time.sleep(3)
    return False

def kafka_consumer():
    try:
        consumer = Consumer({
            'bootstrap.servers': 'kafka:9092',
            'group.id': 'posts-service-consumer',
            'auto.offset.reset': 'earliest'
        })
        
        consumer.subscribe(['post-events', 'user-events'])
        
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                continue
            
            try:
                event = json.loads(msg.value().decode('utf-8'))
            except:
                pass
    except:
        pass

@asynccontextmanager
async def lifespan(app: FastAPI):
    wait_for_consul()
    wait_for_kafka()
    register_service()
    kafka_thread = threading.Thread(target=kafka_consumer, daemon=True)
    kafka_thread.start()
    yield

app = FastAPI(title="Posts Service", lifespan=lifespan)

@app.post("/posts")
async def criar_post(post: PostCreate):
    global post_id_counter
    
    post_data = {
        'id': post_id_counter,
        'text': post.text,
        'user_id': post.user_id,
        'created_at': time.time()
    }
    
    posts_db[post_id_counter] = post_data
    post_id_counter += 1
    
    POST_CREATIONS.inc()
    
    return {"id": post_data['id'], "text": post_data['text'], "user_id": post_data['user_id']}

@app.get("/posts")
async def listar_posts():
    posts = list(posts_db.values())
    POST_VIEWS.inc()
    return posts

@app.get("/posts/{post_id}")
async def get_post(post_id: int):
    post = posts_db.get(post_id)
    if not post:
        raise HTTPException(status_code=404, detail="Post não encontrado")
    
    POST_VIEWS.inc()
    return post

@app.get("/posts/usuario/{user_id}")
async def get_posts_usuario(user_id: int):
    user_posts = [post for post in posts_db.values() if post['user_id'] == user_id]
    POST_VIEWS.inc()
    return user_posts

@app.get("/health")
async def health():
    return {"status": "healthy"}

@app.get("/metrics")
async def metrics():
    return Response(generate_latest(), media_type="text/plain")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8002)
