"""Independent dbt plugin. Never overwrite stock Databricks plugin or approve runtime."""
from dbt.adapters.base import AdapterPlugin
from dbt.adapters.overseas_cdc_candidate.impl import CdcCandidateAdapter, CdcCandidateCredentials
from dbt.include.overseas_cdc_candidate import PACKAGE_PATH

Plugin = AdapterPlugin(adapter=CdcCandidateAdapter, credentials=CdcCandidateCredentials,
                       include_path=PACKAGE_PATH, dependencies=["databricks"])
