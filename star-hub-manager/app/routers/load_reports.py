"""Internal service endpoint. End-user bearer credentials do not grant access."""
import secrets

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.orm import Session
from typing import Literal

from app.config import get_settings
from app.db import get_db
from app.services.load_report import record_result

router = APIRouter()


class LoadReport(BaseModel):
    model_config = ConfigDict(extra="forbid")
    execution_id: str = Field(pattern=r"^[a-f0-9]{64}$")
    status: Literal["ok", "failed"]
    dag_id: str = Field(min_length=1, max_length=256)
    airflow_run_id: str = Field(min_length=1, max_length=256)


def authenticate(authorization: str = Header(default="")):
    cfg = get_settings()
    if (len(cfg.load_report_token) < 32 or not cfg.load_execution_bucket
            or not cfg.load_execution_prefix.strip("/") or not cfg.load_receipt_key_arn):
        raise HTTPException(503, "load reporting not configured")
    if not secrets.compare_digest(authorization.encode(), ("Bearer " + cfg.load_report_token).encode()):
        raise HTTPException(403, "invalid service identity")


@router.post("/api/v1/internal/load-records", dependencies=[Depends(authenticate)])
def write_result(report: LoadReport, db: Session = Depends(get_db)):
    record_result(db, report)
    return {"persisted": True, "execution_id": report.execution_id, "status": report.status}
