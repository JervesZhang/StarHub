from datetime import datetime

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.models import CdcUser
from app.services.user_display import attach_user_display_names, user_display_name_map


def test_user_display_name_map_preserves_identity_and_fallbacks():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    CdcUser.__table__.create(engine)
    now = datetime(2026, 9, 19, 0, 0, 0)
    with Session(engine) as db:
        db.add(
            CdcUser(
                username="M589002028",
                password_hash="x",
                display_name="张三",
                role="user",
                enabled=1,
                created_at=now,
                updated_at=now,
            )
        )
        db.commit()

        mapping = user_display_name_map(db, ["M589002028", "system", "deleted-user", ""])
        assert mapping == {
            "M589002028": "张三",
            "system": "system",
            "deleted-user": "deleted-user",
        }


def test_attach_user_display_names_keeps_raw_username_fields():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    CdcUser.__table__.create(engine)
    now = datetime(2026, 9, 19, 0, 0, 0)
    with Session(engine) as db:
        db.add(
            CdcUser(
                username="alice",
                password_hash="x",
                display_name="Alice Zhang",
                role="user",
                enabled=1,
                created_at=now,
                updated_at=now,
            )
        )
        db.commit()

        items = [
            {"created_by": "alice", "updated_by": "system"},
            {"created_by": "deleted-user", "updated_by": ""},
        ]
        attach_user_display_names(db, items, ("created_by", "updated_by"))

        assert items == [
            {
                "created_by": "alice",
                "created_by_display_name": "Alice Zhang",
                "updated_by": "system",
                "updated_by_display_name": "system",
            },
            {
                "created_by": "deleted-user",
                "created_by_display_name": "deleted-user",
                "updated_by": "",
                "updated_by_display_name": "",
            },
        ]
