from motor.motor_asyncio import AsyncIOMotorClient
import os
from typing import Optional
from dotenv import load_dotenv

load_dotenv()

DB_URL = os.getenv("DB_URL")
DB_NAME = os.getenv("DB_NAME")

if not DB_URL:
    raise RuntimeError("DB_URL environment variable not set")

if not DB_NAME:
    raise RuntimeError("DB_NAME environment variable not set")

client: Optional[AsyncIOMotorClient] = None
db = None
uploads_collection = None


async def connect_to_mongo():
    global client, db, uploads_collection

    client = AsyncIOMotorClient(
        DB_URL,
        uuidRepresentation="standard",
        serverSelectionTimeoutMS=5000,
    )

    db = client[DB_NAME]  
    uploads_collection = db.uploads

    await uploads_collection.create_index("dataset_id", unique=True)
    await uploads_collection.create_index("status")

    print(f"Database connected: {DB_NAME}")


async def close_mongo_connection():
    global client
    if client:
        client.close()
        client = None
        print("Database disconnected")


def get_uploads_collection():
    if uploads_collection is None:
        raise RuntimeError("Database not connected")
    return uploads_collection
