from fastapi import APIRouter, Depends, Request
from dependencies import get_uploader
from services.upload.service import DataUploader
from pydantic import BaseModel

router = APIRouter(prefix="/uploads", tags=["Uploads"])


class InitUploadRequest(BaseModel):
    filename: str
    size_bytes: int
    total_chunks: int


# -----------------------
# INIT UPLOAD
# -----------------------
@router.post("/init")
async def init_upload(
    data: InitUploadRequest,
    uploader: DataUploader = Depends(get_uploader),
):
    upload_id = await uploader.init_upload(
        filename=data.filename,
        size_bytes=data.size_bytes,
        total_chunks=data.total_chunks,
    )
    return {"upload_id": upload_id}


# -----------------------
# UPLOAD CHUNK (STREAM)
# -----------------------
@router.put("/chunk")
async def upload_chunk(
    request: Request,
    upload_id: str,
    chunk_index: int,
    uploader: DataUploader = Depends(get_uploader),
):
    await uploader.upload_chunk(
        request=request,
        upload_id=upload_id,
        chunk_index=chunk_index,
    )

    return {
        "status": "chunk_received",
        "upload_id": upload_id,
        "chunk_index": chunk_index,
    }


# -----------------------
# COMPLETE (MERGE)
# -----------------------
@router.post("/complete/{upload_id}")
async def complete_upload(
    upload_id: str,
    uploader: DataUploader = Depends(get_uploader),
):
    file_path = await uploader.complete_upload(upload_id)
    return {
        "status": "upload_completed",
        "path": file_path,
    }


# -----------------------
# GET STATUS
# -----------------------
@router.get("/status/{upload_id}")
async def get_status(
    upload_id: str,
    uploader: DataUploader = Depends(get_uploader),
):
    return await uploader.get_upload(upload_id)
