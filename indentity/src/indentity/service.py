"""Identity Service 应用层入口。"""

from __future__ import annotations

import hashlib
import json

from indentity.models import (
    AddIdentityRequest,
    AddProxiesRequest,
    AddProxiesResult,
    Identity,
    IdentityBundle,
    Proxy,
    ProxyHealthResult,
    ProxyReservation,
    UpstreamProxyPayload,
)
from indentity.storage import IdentityRepository


class IdentityUnavailableError(RuntimeError):
    """当前站点没有可出租 identity。"""


class IdentityOwnershipError(RuntimeError):
    """指定 Fetcher 不持有这个 identity。"""


class IdentityMaterialError(RuntimeError):
    """identity 资源不完整，无法组装 bundle。"""


class ProxyUnavailableError(RuntimeError):
    """代理池中没有可预留的代理。"""


class ProxyReservationError(RuntimeError):
    """代理预留不存在或与请求不匹配。"""


class IdentityService:
    """协调 Identity 材料持久化和使用记录分配。"""

    def __init__(self, repository: IdentityRepository) -> None:
        self.repository = repository

    def add_identity(self, request: AddIdentityRequest) -> Identity:
        """保存笔记本 CLI 提交的完整 Identity 材料。"""
        site_key = request.site_key.strip().lower()

        identity = Identity(
            identity_id=request.identity_id,
            site_key=site_key,
            account_id=request.account_id,
            credential_json=request.credential_json,
            proxy_id=request.proxy_id,
            fingerprint_profile_json=request.fingerprint_profile_json,
            session_json=request.session_json,
        )
        try:
            self.repository.create_identity(identity)
        except ValueError as exc:
            raise ProxyReservationError(str(exc)) from exc
        return identity

    def add_proxy_nodes(self, request: AddProxiesRequest) -> AddProxiesResult:
        """保存 CLI 从订阅解析出的代理节点。"""

        proxy_ids: list[str] = []
        for node in request.proxies:
            canonical = node.model_dump_json(exclude_none=True)
            digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:20]
            proxy_id = f"proxy-{digest}"
            self.repository.save_proxy(
                Proxy(
                    proxy_id=proxy_id,
                    proxy_json=canonical,
                )
            )
            proxy_ids.append(proxy_id)
        return AddProxiesResult(added=len(proxy_ids), proxy_ids=tuple(proxy_ids))

    def reserve_proxy(self, identity_id: str) -> ProxyReservation:
        """为 CLI 人工登录原子预留一个代理。"""

        reservation = self.repository.reserve_available_proxy(
            identity_id=identity_id,
        )
        if reservation is None:
            raise ProxyUnavailableError("no available proxy")
        return reservation

    def release_proxy(self, *, proxy_id: str, identity_id: str) -> None:
        """释放一次失败或取消的人工登录代理预留。"""

        if not self.repository.release_proxy_reservation(
            proxy_id=proxy_id,
            identity_id=identity_id,
        ):
            raise ProxyReservationError("proxy reservation not found")

    def set_proxy_availability(self, *, proxy_id: str, available: bool) -> None:
        """更新尚未绑定 Identity 的代理健康状态。"""

        if not self.repository.set_proxy_availability(proxy_id=proxy_id, available=available):
            raise ProxyReservationError(
                "proxy not found or current state does not allow this transition"
            )

    def check_proxy_health_once(self, checker) -> ProxyHealthResult:
        """Run one proxy health pass and replace failed bound proxies."""

        checked = healthy = replaced = unavailable = 0
        for target in self.repository.list_proxy_health_targets():
            checked += 1
            if checker(target):
                healthy += 1
                continue
            if self.repository.replace_identity_proxy(
                identity_id=target.identity_id,
                failed_proxy_id=target.proxy_id,
            ):
                replaced += 1
            else:
                unavailable += 1
        return ProxyHealthResult(
            checked=checked,
            healthy=healthy,
            replaced=replaced,
            unavailable=unavailable,
        )

    def acquire_browser_identity(
        self,
        *,
        site_key: str,
        owner_instance_id: str,
    ) -> IdentityBundle:
        """为一个 Fetcher 浏览器实例出租一个完整 IdentityBundle。"""

        normalized = site_key.strip().lower()
        identity = self.repository.acquire_available_identity(
            normalized,
            owner_instance_id=owner_instance_id,
        )
        if identity is None:
            raise IdentityUnavailableError(f"no available identity for site_key={normalized!r}")
        return self._create_identity_bundle(identity=identity)

    def release_browser_identity(self, *, identity_id: str, owner_instance_id: str) -> None:
        """释放一次 Fetcher 任务占用的 Identity。"""

        if not self.repository.release_identity(
            identity_id=identity_id,
            owner_instance_id=owner_instance_id,
        ):
            raise IdentityOwnershipError("identity is not occupied by this owner")

    def get_identity_status(self, *, identity_id: str, owner_instance_id: str) -> dict[str, str]:
        """刷新 Identity 心跳，并返回 Fetcher 可判断的状态。"""

        identity = self.repository.touch_identity(
            identity_id=identity_id,
            owner_instance_id=owner_instance_id,
        )
        if identity is None:
            return {
                "identity_id": identity_id,
                "state": "unavailable",
                "reason": "not_found_or_not_owned",
            }
        if identity.status == "unavailable":
            return {
                "identity_id": identity_id,
                "state": "identity_unavailable",
                "reason": "identity_unavailable",
                "updated_at": _datetime_value(identity.updated_at),
            }
        return {
            "identity_id": identity_id,
            "state": "active",
            "reason": "",
            "updated_at": _datetime_value(identity.updated_at),
        }

    def get_browser_identity(
        self,
        *,
        identity_id: str,
        owner_instance_id: str,
    ) -> IdentityBundle:
        """返回当前 owner 持有的 Identity 最新启动材料。"""

        identity = self.repository.touch_identity(
            identity_id=identity_id,
            owner_instance_id=owner_instance_id,
        )
        if identity is None or identity.status != "occupied":
            raise IdentityOwnershipError("identity is not occupied by this owner")
        return self._create_identity_bundle(identity=identity)

    def acquire_browser_identity_lease(
        self,
        *,
        site_key: str,
        owner_instance_id: str,
    ) -> IdentityBundle:
        """兼容旧 acquire_lease API；实际返回 IdentityBundle。"""

        return self.acquire_browser_identity(
            site_key=site_key,
            owner_instance_id=owner_instance_id,
        )

    def _create_identity_bundle(
        self,
        *,
        identity: Identity,
    ) -> IdentityBundle:
        return self._create_lease_bundle(
            identity=identity,
        )

    def get_lease_status(self, lease_id: str) -> dict[str, str]:
        """刷新 heartbeat 并返回使用记录状态。"""

        lease = self.repository.touch_lease(lease_id)
        if lease is None:
            return {"lease_id": lease_id, "state": "unavailable", "reason": "not_found"}
        reason = "" if lease.status == "active" else lease.status
        return {"lease_id": lease_id, "state": lease.status, "reason": reason}

    def _create_lease_bundle(
        self,
        *,
        identity: Identity,
    ) -> IdentityBundle:
        proxy = self.repository.get_proxy(identity.proxy_id)
        if proxy is None:
            raise IdentityMaterialError(
                f"identity {identity.identity_id!r} missing bundle materials: proxy"
            )

        return IdentityBundle(
            identity_id=identity.identity_id,
            site_key=identity.site_key,
            owner_instance_id=identity.owner_instance_id,
            updated_at=identity.updated_at,
            upstream_proxy=_proxy_payload(proxy),
            fingerprint_profile_json=identity.fingerprint_profile_json,
            session_json=identity.session_json,
        )

def _proxy_payload(proxy: Proxy) -> UpstreamProxyPayload:
    data = json.loads(proxy.proxy_json)
    return UpstreamProxyPayload(**data)


def _datetime_value(value) -> str:
    return "" if value is None else value.isoformat()


