"""Identity 元数据存储边界。"""

from indentity.storage.mysql import MySQLIdentityRepository, initialize_schema
from indentity.storage.repository import IdentityRepository

__all__ = [
    "IdentityRepository",
    "MySQLIdentityRepository",
    "initialize_schema",
]
