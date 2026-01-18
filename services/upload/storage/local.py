from .base import StorageBackend
from core import UPLOAD_DIR, DATASET_DIR
from fastapi import Request
from starlette.requests import ClientDisconnect
from asyncio import CancelledError
from typing import AsyncGenerator
from pathlib import Path
import aiofiles
import shutil
import os


class MissingChunkError(Exception):
    pass


class LocalStorage(StorageBackend):

    def __init__(self):
        self.chunk_upload_dir = UPLOAD_DIR
        self.merge_dir = DATASET_DIR
        self.chunk_upload_dir.mkdir(parents=True, exist_ok=True)
        self.merge_dir.mkdir(parents=True, exist_ok=True)


    @staticmethod
    async def request_byte_stream(
        request: Request,
    ) -> AsyncGenerator[bytes, None]:
        try:
            async for data in request.stream():
                if data:
                    yield data
        except ClientDisconnect:
            print("client disconnected.")
            raise
        except CancelledError:
            print("cancelled.")
            raise

    @staticmethod
    async def write_stream_to_file(byte_stream: AsyncGenerator[bytes, None], temp_path: Path):
        async with aiofiles.open(temp_path, "wb") as out_file:
            async for chunk in byte_stream:
                await out_file.write(chunk)
            await out_file.flush()
            # os.fsync(out_file.fileno())
    # -----------------------
    # SAVE CHUNK
    # -----------------------
    async def save_chunk(self, request: Request, upload_id: str, chunk_index: int):
        chunk_dir = self.chunk_upload_dir / upload_id
        chunk_dir.mkdir(parents=True, exist_ok=True)

        final_chunk = chunk_dir / f"{chunk_index}.part"
        temp_chunk = chunk_dir / f"{chunk_index}.part.tmp"

        # Resume support: skip if already uploaded
        if final_chunk.exists():
            return

        try:
            byte_stream = self.request_byte_stream(request)
            await self.write_stream_to_file(byte_stream=byte_stream,
            temp_path=temp_chunk)
            temp_chunk.replace(final_chunk)

        except (ClientDisconnect, CancelledError):
            temp_chunk.unlink(missing_ok=True)
            raise RuntimeError("Client disconnected during chunk upload")

        except Exception:
            temp_chunk.unlink(missing_ok=True)
            raise
        # try:
        #     async with aiofiles.open(temp_chunk, "wb") as out_file:
        #         async for data in request.stream():
        #             await out_file.write(data)

        #         # ensure data is flushed to disk
        #         await out_file.flush()
        #         # os.fsync(out_file.fileno())
            
        #     # atomic rename after successful write
        #     temp_chunk.rename(final_chunk)

        # except CancelledError:
        #     if temp_chunk.exists():
        #         temp_chunk.unlink()
        #     print(f"[UPLOAD] Cancelled during chunk {chunk_index}")
        #     raise

        # except ClientDisconnect:
        #     temp_chunk.unlink(missing_ok=True)
        #     raise RuntimeError("Client disconnected during chunk upload")
        # except Exception:
        #     temp_chunk.unlink(missing_ok=True)
        #     raise

    # -----------------------
    # MERGE CHUNKS
    # -----------------------
    async def merge_chunks(
        self, upload_id: str, total_chunks: int, filename: str
    ) -> str:
        upload_dir = self.chunk_upload_dir / upload_id
        if not upload_dir.exists():
            raise MissingChunkError("Upload directory not found")

        # final_dir
        final_dir = self.merge_dir / "uploads" / upload_id
        final_dir.mkdir(parents=True, exist_ok=True)

        # final path
        final_path = final_dir / filename
        temp_merge_path = final_path.with_suffix(".tmp")

        # Prevent duplicate merges
        if final_path.exists():
            return str(final_path)

        async with aiofiles.open(temp_merge_path, "wb") as out_file:
            for i in range(total_chunks):
                part_file = upload_dir / f"{i}.part"

                if not part_file.exists():
                    raise MissingChunkError(f"Missing chunk {i}")

                async with aiofiles.open(part_file, "rb") as infile:
                    while True:
                        data = await infile.read(1024 * 1024)
                        if not data:
                            break
                        await out_file.write(data)

            # flush merged file safely
            await out_file.flush()
            os.fsync(out_file.fileno())

        # atomic finalize
        temp_merge_path.rename(final_path)

        # cleanup chunks after successful merge
        shutil.rmtree(upload_dir, ignore_errors=True)

        return str(final_path)
