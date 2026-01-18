from services.upload import DataUploader

from services.upload.storage import LocalStorage
from services.upload.repository import MetadataRepository


storage_backend = LocalStorage()
metadata_repo = MetadataRepository()
data_uploader = DataUploader(storage_backend, metadata_repo)


def get_uploader():
    return data_uploader