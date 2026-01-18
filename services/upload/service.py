from fastapi import HTTPException, Request
from services.upload.storage.local import MissingChunkError
from asyncio import CancelledError

class DataUploader:

    def __init__(self, storage_backend, metadata_repo):
        self.storage = storage_backend
        self.metadata = metadata_repo

    # --------------------------------------------------
    # VALIDATION
    # --------------------------------------------------
    def validate_file(self, filename: str):
        if not filename.lower().endswith(".csv"):
            raise HTTPException(
                status_code=400,
                detail="Only CSV files are supported"
            )

    # --------------------------------------------------
    # INIT UPLOAD
    # --------------------------------------------------
    async def init_upload(
        self,
        filename: str,
        size_bytes: int,
        total_chunks: int
    ) -> str:
        self.validate_file(filename)

        return await self.metadata.create_upload(
            filename=filename,
            size_bytes=size_bytes,
            total_chunks=total_chunks
        )

    # --------------------------------------------------
    # UPLOAD CHUNK (STREAMED)
    # --------------------------------------------------
    async def upload_chunk(
        self,
        request: Request,
        upload_id: str,
        chunk_index: int
    ) -> None:
        # ensure upload exists
        meta = await self.metadata.get_upload(upload_id)
        if not meta:
            raise HTTPException(status_code=404, detail="Upload not found")

        # skip already uploaded chunk (resume support)
        if chunk_index in meta["received_chunks"]:
            return

        try:
            await self.storage.save_chunk(
                request=request,
                upload_id=upload_id,
                chunk_index=chunk_index
            )

            # await self.metadata.mark_chunk_received(
            #     upload_id=upload_id,
            #     chunk_index=chunk_index
            # )

        except CancelledError:
            print(f"Client disconnected during chunk {chunk_index}")
            raise

        except MissingChunkError as e:
            await self.metadata.fail_upload(upload_id, str(e))
            raise HTTPException(status_code=400, detail=str(e))

        except Exception as e:
            await self.metadata.fail_upload(upload_id, str(e))
            raise HTTPException(
                status_code=500,
                detail=f"Chunk {chunk_index} upload failed"
            )

    # --------------------------------------------------
    # COMPLETE UPLOAD (MERGE)
    # --------------------------------------------------
    async def complete_upload(self, upload_id: str) -> str:
        meta = await self.metadata.get_upload(upload_id)
        if not meta:
            raise HTTPException(status_code=404, detail="Upload not found")

        # idempotent completion
        if meta["status"] == "completed":
            return meta["file_path"]

        try:
            file_path = await self.storage.merge_chunks(
                upload_id=upload_id,
                total_chunks=meta["total_chunks"],
                filename=meta["filename"],
            )
        except MissingChunkError as e:
            await self.metadata.fail_upload(upload_id, str(e))
            raise HTTPException(status_code=400, detail=str(e))

        await self.metadata.complete_upload(upload_id, file_path)
        return file_path

    # --------------------------------------------------
    # GET STATUS (RESUME SUPPORT)
    # --------------------------------------------------
    async def get_upload(self, upload_id: str):
        upload = await self.metadata.get_upload(upload_id)
        if not upload:
            raise HTTPException(status_code=404, detail="Upload not found")

        return upload
