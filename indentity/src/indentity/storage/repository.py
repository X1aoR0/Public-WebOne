"""Identity 元数据仓库协议。"""

from __future__ import annotations

from typing import Protocol, runtime_checkable

from indentity.models import (
    Identity,
    IdentityLease,
    Proxy,
    ProxyHealthTarget,
    ProxyReservation,
)


@runtime_checkable
class IdentityRepository(Protocol):
    """Service 层依赖的最小持久化边界。"""

    def save_proxy(self, proxy: Proxy) -> None:
        """保存或更新代理资源。"""

    def get_proxy(self, proxy_id: str) -> Proxy | None:
        """按 ID 查询代理资源。"""

    def reserve_available_proxy(
        self,
        *,
        identity_id: str,
    ) -> ProxyReservation | None:
        """原子预留一个可用代理。"""

    def release_proxy_reservation(self, *, proxy_id: str, identity_id: str) -> bool:
        """释放属于指定 Identity 的代理预留。"""

    def set_proxy_availability(self, *, proxy_id: str, available: bool) -> bool:
        """根据健康检查结果更新代理可用性。"""

    def list_proxy_health_targets(self) -> list[ProxyHealthTarget]:
        """List identity-bound proxies that should be health checked."""

    def replace_identity_proxy(self, *, identity_id: str, failed_proxy_id: str) -> bool:
        """Replace an identity's failed proxy with an available proxy."""

    def create_identity(self, identity: Identity) -> None:
        """使用已预留代理原子创建完整 Identity。"""

    def acquire_available_identity(
        self,
        site_key: str,
        *,
        owner_instance_id: str,
    ) -> Identity | None:
        """占用并返回指定站点的一个可用 Identity。"""

    def get_identity(self, identity_id: str) -> Identity | None:
        """按 ID 查询 Identity。"""

    def release_identity(self, *, identity_id: str, owner_instance_id: str) -> bool:
        """释放指定 owner 当前占用的 Identity。"""

    def touch_identity(self, *, identity_id: str, owner_instance_id: str) -> Identity | None:
        """刷新指定 owner 当前占用的 Identity 心跳并返回状态。"""

    def save_lease(self, lease: IdentityLease) -> None:
        """保存或更新浏览器实例使用记录。"""

    def touch_lease(self, lease_id: str) -> IdentityLease | None:
        """刷新使用记录最近访问时间并返回使用记录。"""
