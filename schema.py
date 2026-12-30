"""Strict telemetry and control schemas; all times normalized at ingestion."""
from datetime import datetime,timezone
from typing import Literal
from pydantic import BaseModel,ConfigDict,Field,AwareDatetime,field_validator
class Strict(BaseModel):
    model_config=ConfigDict(extra="forbid",allow_inf_nan=False)
class Event(Strict):
    schema_version:Literal[1]=1
    event_id:str=Field(pattern=r"^[A-Za-z0-9_.:-]{1,100}$")
    service:str=Field(pattern=r"^[a-zA-Z0-9_-]{1,40}$")
    event_time:AwareDatetime
    status:int=Field(ge=100,le=599,strict=True)
    latency_ms:float=Field(ge=0,le=120000,strict=True)
    @field_validator("event_time")
    @classmethod
    def time_bounds(cls,v):
        v=v.astimezone(timezone.utc)
        if not datetime(2000,1,1,tzinfo=timezone.utc)<=v<datetime(2100,1,1,tzinfo=timezone.utc):raise ValueError("event_time must be within 2000–2099 UTC")
        return v
class Batch(Strict):
    events:list[Event]=Field(min_length=1,max_length=500)
class Seed(Strict):
    seed:int=Field(default=42,ge=0,le=2**31-1)
    count:int=Field(default=200,ge=1,le=500)
    anchor:AwareDatetime=datetime(2026,1,1,12,tzinfo=timezone.utc)
    scenario:Literal["normal","incident"]="normal"
class Process(Strict):
    limit:int=Field(default=500,ge=1,le=5000)
