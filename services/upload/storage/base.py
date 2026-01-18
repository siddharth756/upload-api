from abc import ABC, abstractmethod

from fastapi import Request


class StorageBackend(ABC):

    # save_chunk
    @abstractmethod
    async def save_chunk(self, request: Request, upload_id: str, chunk_index: int):
        pass

    # merge_chunk
    @abstractmethod
    async def merge_chunks(self, upload_id: str, total_chunk: int, filename: str):
        pass
