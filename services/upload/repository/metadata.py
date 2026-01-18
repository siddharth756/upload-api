import uuid
from datetime import datetime, timezone
from core.db import get_uploads_collection
from pymongo import ReturnDocument


class UploadNotFoundError(Exception):
    pass


class MetadataRepository:

    def _get_collection(self):
        return get_uploads_collection()

    # --------------------------------------------------
    # CREATE UPLOAD (INIT)
    # --------------------------------------------------
    async def create_upload(
        self,
        filename: str,
        size_bytes: int,
        total_chunks: int
    ) -> str:
        col = self._get_collection()

        upload_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)

        doc = {
            "dataset_id": upload_id,
            "filename": filename,
            "size_bytes": size_bytes, 
            "total_chunks": total_chunks,
            "status": "uploading",
            "received_chunks": [],
            "created_at": now,
            "updated_at": now,
        }

        await col.insert_one(doc)
        return upload_id

    # --------------------------------------------------
    # MARK CHUNK RECEIVED (RESUME SAFE)
    # --------------------------------------------------
    async def mark_chunk_received(
        self,
        upload_id: str,
        chunk_index: int
    ) -> None:
        col = self._get_collection()

        result = await col.update_one(
            {"dataset_id": upload_id},
            {
                "$addToSet": {"received_chunks": int(chunk_index)},
                "$set": {"updated_at": datetime.now(timezone.utc)}
            }
        )

        if result.matched_count == 0:
            raise UploadNotFoundError("Upload not found")

    # --------------------------------------------------
    # COMPLETE UPLOAD (IDEMPOTENT)
    # --------------------------------------------------
    async def complete_upload(
        self,
        upload_id: str,
        file_path: str
    ) -> None:
        col = self._get_collection()

        now = datetime.now(timezone.utc)

        doc = await col.find_one_and_update(
            {
                "dataset_id": upload_id,
                "status": {"$ne": "completed"}
            },
            {
                "$set": {
                    "status": "completed",
                    "file_path": file_path,
                    "completed_at": now,
                    "updated_at": now,
                }
            },
            return_document=ReturnDocument.AFTER
        )

        if not doc:
            return

    # --------------------------------------------------
    # FAIL UPLOAD (OPTIONAL BUT IMPORTANT)
    # --------------------------------------------------
    async def fail_upload(
        self,
        upload_id: str,
        reason: str
    ) -> None:
        col = self._get_collection()

        await col.update_one(
            {"dataset_id": upload_id},
            {
                "$set": {
                    "status": "failed",
                    "error": reason,
                    "failed_at": datetime.now(timezone.utc),
                    "updated_at": datetime.now(timezone.utc),
                }
            }
        )

    # --------------------------------------------------
    # GET UPLOAD (USED FOR RESUME)
    # --------------------------------------------------
    async def get_upload(self, upload_id: str):
        col = self._get_collection()

        upload = await col.find_one({"dataset_id": upload_id})
        if not upload:
            return None

        return upload

    # --------------------------------------------------
    # GET MISSING CHUNKS (RESUME SUPPORT)
    # --------------------------------------------------
    async def get_missing_chunks(self, upload_id: str) -> list[int]:
        upload = await self.get_upload(upload_id)
        if not upload:
            raise UploadNotFoundError("Upload not found")

        received = set(upload["received_chunks"])
        total = upload["total_chunks"]

        return [i for i in range(total) if i not in received]













# import uuid
# from datetime import datetime, timezone
# from core.db import get_uploads_collection
# from services import upload


# class UploadNotFoundError(Exception):
#     pass


# class MetadataRepository:

#     def __init__(self):
#         self.meta = {}

#     # def _get_collection(self):
#     #     return get_uploads_collection()

#     def create_upload(self, filename: str, size_mb: float) -> str:
#         # col = self._get_collection()

#         upload_id = str(uuid.uuid4())
#         doc = {
#             "upload_id": upload_id,
#             "filename": filename,
#             "size_mb": size_mb,
#             "status": "initiated",
#             "created_at": datetime.now(timezone.utc),
#             "received_chunks": [],
#         }

#         # try:
#         #     await col.insert_one(doc)
#         # except Exception as e:
#         #     raise RuntimeError("Failed to create upload metadata") from e
#         self.meta[upload_id] = doc

#         return upload_id

#     def mark_chunk_received(self, upload_id: str, chunk_index: int):
#         # col = self._get_collection()

#         # result = await col.update_one(
#         #     {"upload_id": upload_id},
#         #     {"$addToSet": {"received_chunks": int(chunk_index)}}
#         # )

#         # if result.matched_count == 0:
#         #     raise UploadNotFoundError("Upload not found")

#         self.meta[upload_id]["received_chunks"].add(chunk_index)

#     def complete_upload(self, upload_id: str, file_path: str):
#         # col = self._get_collection()

#         # result = await col.update_one(
#         #     {"upload_id": upload_id},
#         #     {
#         #         "$set": {
#         #             "status": "completed",
#         #             "file_path": file_path,
#         #             "completed_at": datetime.now(timezone.utc),
#         #         }
#         #     },
#         # )

#         # if result.matched_count == 0:
#         #     raise UploadNotFoundError("Upload not found")
#         self.meta[upload_id]["status"] = "completed"
#         self.meta[upload_id]["file_path"] = file_path

#     # async def fail_upload(self, upload_id: str, reason: str):
#     #     col = self._get_collection()

#     #     await col.update_one(
#     #         {"upload_id": upload_id},
#     #         {
#     #             "$set": {
#     #                 "status": "failed",
#     #                 "error": reason,
#     #                 "failed_at": datetime.now(timezone.utc),
#     #             }
#     #         },
#     #     )

#     def get_upload(self, upload_id: str):
#         # col = self._get_collection()

#         # upload = await col.find_one({"upload_id": upload_id})
#         # if not upload:
#         #     raise UploadNotFoundError("Upload not found")

#         upload = self.meta.get(upload_id)
        
#         if not upload:
#             return None

#         return upload

