"""Identity Service 第一阶段使用的核心数据结构。"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum

from typing import Any

from pydantic import BaseModel, ConfigDict, Field, PositiveInt


def utc_now() -> datetime:
    """返回带 UTC 时区的当前时间。"""

    return datetime.now(timezone.utc)


class IdentityStatus(StrEnum):
    """完整浏览器身份资源状态。"""

    AVAILABLE = "available"
    OCCUPIED = "occupied"
    UNAVAILABLE = "unavailable"


class ProxyStatus(StrEnum):
    """代理池中代理的分配和健康状态。"""

    AVAILABLE = "available"
    RESERVED = "reserved"
    OCCUPIED = "occupied"
    UNAVAILABLE = "unavailable"


class LeaseStatus(StrEnum):
    """Fetcher browser identity status."""

    ACTIVE = "active"
    IDENTITY_UPDATED = "identity_updated"
    IDENTITY_UNAVAILABLE = "identity_unavailable"
    UNAVAILABLE = "unavailable"


class Proxy(BaseModel):
    """可绑定到 identity 的上游代理配置。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    proxy_id: str = Field(min_length=1)
    proxy_json: str = Field(min_length=1)
    status: ProxyStatus = ProxyStatus.AVAILABLE


class ProxyHealthTarget(BaseModel):
    """Identity-bound proxy selected for periodic health checks."""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    identity_id: str = Field(min_length=1)
    proxy_id: str = Field(min_length=1)
    proxy_json: str = Field(min_length=1)


class ProxyHealthResult(BaseModel):
    """Summary of one proxy health-check pass."""

    model_config = ConfigDict(frozen=True)

    checked: int = 0
    healthy: int = 0
    replaced: int = 0
    unavailable: int = 0


class UpstreamProxyPayload(BaseModel):
    """Identity 下发给 Fetcher 的上游代理原始配置。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    name: str = Field(min_length=1)
    type: str = Field(min_length=1)
    server: str = Field(min_length=1)
    port: PositiveInt
    username: str | None = None
    password: str | None = None
    cipher: str | None = None
    uuid: str | None = None
    extra: dict[str, Any] = Field(default_factory=dict)


class AddIdentityRequest(BaseModel):
    """笔记本 CLI 提交给 Identity Service 的完整入库材料。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True, extra="forbid")

    identity_id: str = Field(min_length=1)
    site_key: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    credential_json: str = Field(min_length=1)
    proxy_id: str = Field(min_length=1)
    fingerprint_profile_json: str = Field(min_length=1)
    session_json: str = Field(min_length=1)


class AddProxiesRequest(BaseModel):
    """CLI 提交给 Identity Service 的代理节点集合。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True, extra="forbid")

    proxies: tuple[UpstreamProxyPayload, ...] = Field(min_length=1)


class AddProxiesResult(BaseModel):
    """批量添加代理后的结果。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    added: int
    proxy_ids: tuple[str, ...]


class AcquireIdentityRequest(BaseModel):
    """Fetcher 请求占用一个可用 Identity。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    site_key: str = Field(min_length=1)
    owner_instance_id: str = Field(min_length=1)


class ReleaseIdentityRequest(BaseModel):
    """Fetcher 完成一次使用后释放 Identity。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    identity_id: str = Field(min_length=1)
    owner_instance_id: str = Field(min_length=1)


class ReserveProxyRequest(BaseModel):
    """为准备创建的 Identity 预留一个代理。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    identity_id: str = Field(min_length=1)


class ProxyReservation(BaseModel):
    """CLI 人工登录期间独占的代理预留。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    proxy_id: str = Field(min_length=1)
    upstream_proxy: UpstreamProxyPayload


class ReleaseProxyRequest(BaseModel):
    """释放一次尚未绑定 Identity 的代理预留。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    proxy_id: str = Field(min_length=1)
    identity_id: str = Field(min_length=1)


class SetProxyAvailabilityRequest(BaseModel):
    """健康检查或人工操作更新代理可用性。"""

    model_config = ConfigDict(frozen=True, extra="forbid")

    proxy_id: str = Field(min_length=1)
    available: bool


class Identity(BaseModel):
    """绑定账号、代理、指纹和 Session 的身份。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    identity_id: str = Field(min_length=1)
    site_key: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    credential_json: str = Field(min_length=1)
    proxy_id: str = Field(min_length=1)
    fingerprint_profile_json: str = Field(min_length=1)
    session_json: str = Field(min_length=1)
    status: IdentityStatus = IdentityStatus.AVAILABLE
    owner_instance_id: str | None = None
    created_at: datetime = Field(default_factory=utc_now)
    heartbeat_at: datetime | None = None
    updated_at: datetime | None = None


class IdentityLease(BaseModel):
    """Fetcher 浏览器实例对一个 Identity 的独占使用权。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    lease_id: str = Field(min_length=1)
    identity_id: str = Field(min_length=1)
    owner_instance_id: str = Field(min_length=1)
    created_at: datetime = Field(default_factory=utc_now)
    heartbeat_at: datetime = Field(default_factory=utc_now)
    status: LeaseStatus = LeaseStatus.ACTIVE


class IdentityBundle(BaseModel):
    """Identity Service 交给 Fetcher 的最小启动材料。"""

    model_config = ConfigDict(frozen=True, use_enum_values=True)

    identity_id: str = Field(min_length=1)
    site_key: str = Field(min_length=1)
    owner_instance_id: str | None = None
    updated_at: datetime | None = None
    upstream_proxy: UpstreamProxyPayload
    fingerprint_profile_json: str = Field(min_length=1)
    session_json: str = Field(min_length=1)
