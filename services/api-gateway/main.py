import os
import time
import uuid
import httpx
import logging
import redis.asyncio as redis
from fastapi import FastAPI, Request, Response, HTTPException
from fastapi.responses import JSONResponse

logger = logging.getLogger("api-gateway")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler()
logger.addHandler(handler)

app = FastAPI(title="API Gateway")

# Environment configurations (Injectable via Docker)
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))
ORDER_SERVICE_URL = os.getenv("ORDER_SERVICE_URL", "http://order-service:3001/internal")
INVENTORY_SERVICE_URL = os.getenv("INVENTORY_SERVICE_URL", "http://inventory-service:3002/internal")

# Redis Connection for Rate Limiting
redis_client = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

# --- REQUIREMENT #15: In-Memory Circuit Breaker ---
class CircuitBreaker:
    def __init__(self, name: str, failure_threshold: int = 5, recovery_timeout: float = 15.0):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.failures = 0
        self.state = "CLOSED"
        self.last_failure_time = 0.0

    def record_failure(self):
        self.failures += 1
        if self.failures >= self.failure_threshold or self.state == "HALF_OPEN":
            self.state = "OPEN"
            self.last_failure_time = time.time()
            logger.warning(f"Circuit Breaker [{self.name}] TRIPPED to OPEN state!")

    def record_success(self):
        if self.state != "CLOSED":
            logger.info(f"Circuit Breaker [{self.name}] RECOVERED. Resetting to CLOSED state.")
        self.failures = 0
        self.state = "CLOSED"

    def check_state(self):
        if self.state == "OPEN":
            if time.time() - self.last_failure_time > self.recovery_timeout:
                self.state = "HALF_OPEN"
                logger.info(f"Circuit Breaker [{self.name}] entering HALF_OPEN state for testing.")
                return True
            return False
        return True

# Initialize distinct breakers for distinct microservices
breakers = {
    ORDER_SERVICE_URL: CircuitBreaker("OrderService"),
    INVENTORY_SERVICE_URL: CircuitBreaker("InventoryService")
}

def get_breaker(url: str) -> CircuitBreaker:
    if url.startswith(ORDER_SERVICE_URL):
        return breakers[ORDER_SERVICE_URL]
    return breakers[INVENTORY_SERVICE_URL]

@app.middleware("http")
async def add_request_id(request: Request, call_next):
    """Assigns a UUID v4 Request ID if not provided, and propagates it."""
    req_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    request.state.request_id = req_id
    response = await call_next(request)
    response.headers["X-Request-ID"] = req_id
    return response

@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    """Enforces 100 requests per sliding 60 seconds per user (or IP fallback)."""
    if request.url.path == "/api/v1/health":
        return await call_next(request)

    user_id = request.headers.get("X-User-ID")
    identifier = user_id if user_id else request.client.host
    redis_key = f"rate_limit:sliding:{identifier}"
    
    now = time.time()
    window_start = now - 60

    # Redis Pipeline for atomic sliding window execution
    async with redis_client.pipeline(transaction=True) as pipe:
        pipe.zremrangebyscore(redis_key, 0, window_start)
        pipe.zcard(redis_key)
        pipe.zadd(redis_key, {str(uuid.uuid4()): now})
        pipe.expire(redis_key, 60)
        results = await pipe.execute()

    request_count = results[1]

    # Strict > 100 Enforcement
    if request_count >= 100:
        oldest_records = await redis_client.zrange(redis_key, 0, 0, withscores=True)
        if oldest_records:
            oldest_time = oldest_records[0][1]
            retry_after = int(60 - (now - oldest_time))
        else:
            retry_after = 60
            
        logger.warning(f"Rate limit exceeded for {identifier}. Blocking request.")
        return JSONResponse(
            status_code=429,
            content={"detail": "Too Many Requests"},
            headers={"Retry-After": str(max(1, retry_after))}
        )

    return await call_next(request)

async def proxy_request(request: Request, target_url: str):
    """Handles forwarding with Circuit Breaking."""
    breaker = get_breaker(target_url)
    
    # Fast-fail if the circuit is currently blown
    if not breaker.check_state():
        logger.error(f"Circuit OPEN for {breaker.name}. Fast-failing request.")
        raise HTTPException(status_code=503, detail=f"Service {breaker.name} is currently unavailable (Circuit Open)")

    headers = dict(request.headers)
    headers.pop("host", None)
    headers["X-Request-ID"] = request.state.request_id

    async with httpx.AsyncClient() as client:
        try:
            response = await client.request(
                method=request.method,
                url=target_url,
                headers=headers,
                content=await request.body(),
                timeout=5.0 # Keep this tight so failures register quickly
            )
            
            # 500+ codes signify server failures, triggering the breaker
            if response.status_code >= 500:
                breaker.record_failure()
                raise HTTPException(status_code=502, detail="Unhandled downstream error")
                
            # Success! Reset the breaker
            breaker.record_success()
            return Response(
                content=response.content,
                status_code=response.status_code,
                headers=dict(response.headers)
            )
            
        except httpx.RequestError as e:
            breaker.record_failure()
            logger.error(f"Network failure reaching downstream: {e}")
            raise HTTPException(status_code=503, detail="Downstream service unreachable")

# --- Routing ---
@app.post("/api/v1/orders")
async def create_order(request: Request):
    return await proxy_request(request, f"{ORDER_SERVICE_URL}/orders")

@app.get("/api/v1/orders/{orderId}")
async def get_order(request: Request, orderId: str):
    return await proxy_request(request, f"{ORDER_SERVICE_URL}/orders/{orderId}")

@app.get("/api/v1/orders/user/{userId}")
async def get_user_orders(request: Request, userId: str):
    query = request.url.query
    url = f"{ORDER_SERVICE_URL}/orders/user/{userId}?{query}" if query else f"{ORDER_SERVICE_URL}/orders/user/{userId}"
    return await proxy_request(request, url)

@app.delete("/api/v1/orders/{orderId}")
async def cancel_order(request: Request, orderId: str):
    return await proxy_request(request, f"{ORDER_SERVICE_URL}/orders/{orderId}/cancel")

@app.get("/api/v1/products")
async def list_products(request: Request):
    query = request.url.query
    url = f"{INVENTORY_SERVICE_URL}/products?{query}" if query else f"{INVENTORY_SERVICE_URL}/products"
    return await proxy_request(request, url)

@app.get("/api/v1/products/{productId}")
async def get_product(request: Request, productId: str):
    return await proxy_request(request, f"{INVENTORY_SERVICE_URL}/products/{productId}")

@app.get("/api/v1/health")
async def composite_health_check():
    health_status = {
        "status": "UP",
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "gateway_dependencies": {
            "redis": "DOWN",
            "order-service": breakers[ORDER_SERVICE_URL].state, # Surface circuit states!
            "inventory-service": breakers[INVENTORY_SERVICE_URL].state
        }
    }
    
    try:
        if await redis_client.ping():
            health_status["gateway_dependencies"]["redis"] = "UP"
    except Exception:
        health_status["status"] = "DEGRADED"

    # Evaluate absolute failure state
    if "OPEN" in health_status["gateway_dependencies"].values() or health_status["gateway_dependencies"]["redis"] == "DOWN":
        health_status["status"] = "DEGRADED"
        return JSONResponse(status_code=503, content=health_status)

    return health_status