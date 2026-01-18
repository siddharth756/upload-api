from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from dotenv import load_dotenv
from contextlib import asynccontextmanager
import uvicorn

from middleware.request_logger import request_logger_middleware
from core.db import connect_to_mongo, close_mongo_connection

load_dotenv()


# -----------------------
# APP LIFESPAN
# -----------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    await connect_to_mongo()
    yield
    await close_mongo_connection()


app = FastAPI(lifespan=lifespan)


# -----------------------
# CORS
# -----------------------
origins = [
    "http://127.0.0.1:5500",
    "http://localhost:5500",
    "http://localhost:5173",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"]
)


# -----------------------
# MIDDLEWARE
# -----------------------
app.middleware("http")(request_logger_middleware)


# -----------------------
# ROUTES
# -----------------------
from routes import router
app.include_router(router)


# -----------------------
# ENTRYPOINT
# -----------------------
if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="127.0.0.1",
        port=8000,
        log_level="debug",
        reload=False,           
        timeout_keep_alive=600,
        proxy_headers=True,
    )
