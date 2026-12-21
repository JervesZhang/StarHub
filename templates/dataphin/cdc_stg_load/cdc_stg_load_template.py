#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
已下线：仓内不再落 StarRocks STG。

OSS `hr=*.parquet` 即 Landing / STG；入仓由 `cdc_ods_load` 直接
`FILES(parquet)` 打平写入 `ods_*_hi`。

存量 Dataphin 任务若仍调度本节点，本模板空跑成功，避免挡住
evolve → ods。请尽快下线 `cdc_stg_load_*`，并把上游改到
`cdc_schema_evolve_*` → `cdc_ods_load_*`。
"""

from __future__ import annotations

import logging
import sys

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    stream=sys.stdout,
)
LOG = logging.getLogger("cdc_stg_load")


def main() -> int:
    LOG.warning(
        "cdc_stg_load retired: OSS landing writes ODS directly; "
        "unpublish this task and depend cdc_ods_load on cdc_schema_evolve"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
