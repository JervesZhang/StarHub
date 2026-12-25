from __future__ import annotations


class SourceMysqlError(RuntimeError):
    pass


class ConflictError(ValueError):
    """资源已存在，应对应 HTTP 409。"""


class DownstreamRefError(Exception):
    """停用/删除被下游引用阻断，应对应 HTTP 409 且 detail 为对象。"""

    def __init__(self, message: str, *, refs: list[dict[str, str]] | None = None):
        super().__init__(message)
        self.refs = list(refs or [])
        self.code = "downstream_refs"


class KafkaTopicError(RuntimeError):
    """业务/schema Topic 预建或安全验证失败（先于 connector 创建/变更执行，失败须阻断）。
    上游失败 502，依赖未配置 503，超时 504。
    """


class DataphinError(RuntimeError):
    """Dataphin OpenAPI 调用失败（配置缺失 / SDK 未安装 / 远端报错）。"""


class DependencyNotConfigured(RuntimeError):
    """Airflow / S3 / Databricks / SQL Engine 等依赖未配置，对应 HTTP 503。"""


class AirflowError(RuntimeError):
    """Airflow REST 调用失败。"""


class S3Error(RuntimeError):
    """S3 读写或探测失败。"""


class DatabricksError(RuntimeError):
    """Databricks SQL / Unity Catalog 查询失败。"""


class TokenInvalidError(ValueError):
    """ERP JWT 缺失、格式错误或必要 claim 不完整。"""


class TokenExpiredError(ValueError):
    """ERP JWT exp 已过期。"""


class ErpNotConfiguredError(RuntimeError):
    """ERP_API_BASE_URL 未配置。"""


class ErpUnauthorizedError(RuntimeError):
    """ERP 拒绝 token（401/403 或业务码非 200）。"""


class ErpUserInfoRequestError(RuntimeError):
    """调用 ERP queryCurrentUserInfo 网络/协议失败。"""


class ErpUserNotFoundError(RuntimeError):
    """ERP 用户无法对应到本地账号。"""


class ErpRateLimitedError(RuntimeError):
    """登录接口触发限流。"""
