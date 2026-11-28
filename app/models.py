from pydantic import BaseModel


class CreateJobRequest(BaseModel):
    key: str
    payload: dict
