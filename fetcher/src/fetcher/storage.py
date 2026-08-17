"""Raw Storage：负责保存抓取原文和 metadata。"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import timezone
from hashlib import sha256
from pathlib import Path

from fetcher.models import CrawlResult, RawDocumentMetadata


@dataclass(frozen=True)
class StoredDocument:
    """一次 Raw Storage 写入后的文件路径和 metadata。"""

    body_path: Path | None
    metadata_path: Path
    metadata: RawDocumentMetadata

# RawStorage 原生存储
# 
@dataclass(frozen=True)
class RawStorage:
    """把抓取结果写入稳定的 data/raw 目录结构。"""
    # storage的root目录
    root: Path

    def write_result(self, result: CrawlResult) -> StoredDocument:
        """写入 backend 返回的 CrawlResult。

        Core 调用这个方法完成落盘，具体 backend 不直接依赖 RawStorage。
        """

        if result.metadata is None:
            raise ValueError("crawl result must include metadata before storage")
        return self.write(result.metadata, result.body)

    # 写方法，第一个参数是metaData，第二个参数是抓回来的原始响应内容
    def write(self, metadata: RawDocumentMetadata, body: bytes | None) -> StoredDocument:
        """写入 body 和 metadata，并返回带落盘路径的新 metadata。"""
        # 会先按时间建立分区
        partition = self._partition(metadata)
        # 在时间分区下创建meta
        metadata_dir = partition / "meta"
        metadata_dir.mkdir(parents=True, exist_ok=True)

        body_path: Path | None = None
        body_sha256 = metadata.body_sha256
        body_bytes = metadata.body_bytes
        # 把body写到文件里
        if body is not None:    
            body_sha256 = sha256(body).hexdigest()
            body_bytes = len(body)
            # 根据content_type决定body的文件路径
            # content_type = "text/html; charset=utf-8"
            # 文件路径就是 data/raw/crawl/date=2026-07-28/hour=12/html/<url_hash>.html
            body_path = self._body_path(partition, metadata)
            body_path.parent.mkdir(parents=True, exist_ok=True)
            body_path.write_bytes(body)
        stable_url_hash = metadata.url_hash or url_hash(str(metadata.url))
        # 把 body_path / body_sha256 / body_bytes 补回 metadata 
        # 因为RawDocumentMetadata 被设置成了frozen，所以不能修改，这里只能修改
        updated_metadata = metadata.model_copy(
            update={
                "url_hash": stable_url_hash,
                "body_path": str(body_path) if body_path is not None else metadata.body_path,
                "body_sha256": body_sha256,
                "body_bytes": body_bytes,
            }
        )
        # 写metajson
        metadata_path = metadata_dir / f"{stable_url_hash}.metadata.json"
        metadata_path.write_text(
            # 单行 JSON 对象便于 Spark 直接按 JSON/JSONL 读取 meta 目录。
            json.dumps(updated_metadata.model_dump(mode="json"), ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        # 返回StoredDocument
        return StoredDocument(
            body_path=body_path,
            metadata_path=metadata_path,
            metadata=updated_metadata,
        )

    def read_metadata(self, metadata_path: Path) -> RawDocumentMetadata:
        """读取 metadata JSON 并恢复为 RawDocumentMetadata。"""

        return RawDocumentMetadata.model_validate_json(metadata_path.read_text(encoding="utf-8"))
    
    # partition现在是按data + hour创建的
    def _partition(self, metadata: RawDocumentMetadata) -> Path:
        fetched_at = metadata.fetched_at.astimezone(timezone.utc)
        date = fetched_at.date().isoformat()
        hour = f"{fetched_at.hour:02d}"
        return self.root / "crawl" / f"date={date}" / f"hour={hour}"

    def _body_path(self, partition: Path, metadata: RawDocumentMetadata) -> Path:
        suffix = _body_suffix(metadata.content_type)
        subdir = _body_subdir(metadata.content_type)
        # 文件名是URL Hash
        stable_url_hash = metadata.url_hash or url_hash(str(metadata.url))
        return partition / subdir / f"{stable_url_hash}{suffix}"


def url_hash(url: str) -> str:
    """生成稳定 URL hash，用作文件名。"""

    return sha256(url.encode("utf-8")).hexdigest()

# content_type 到目录
#   text/html; charset=utf-8 -> html/*.html
#   application/json         -> json/*.json
#   application/problem+json -> json/*.json
#   image/jpeg               -> binary/*.bin
#   text/plain               -> binary/*.bin

def _body_subdir(content_type: str) -> str:
    normalized = content_type.lower()
    if "text/html" in normalized:
        return "html"
    if "application/json" in normalized or normalized.endswith("+json"):
        return "json"
    return "binary"

# content_type 到文件名后缀
def _body_suffix(content_type: str) -> str:
    normalized = content_type.lower()
    if "text/html" in normalized:
        return ".html"
    if "application/json" in normalized or normalized.endswith("+json"):
        return ".json"
    return ".bin"
