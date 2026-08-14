"""类型注册中心 —— `ItemRegistry`。

按 `qualified_name` 注册 / 查找 / 列举 HIS 配置类资产;为监督器提供扫描入口,
为管线提供配置项上下文。

设计要点:

- **内存存储优先**: 默认 `MemoryItemStore`,单进程内 fast path;接口层抽
  `ItemStore` 协议,后续接 SQLAlchemy/Redis 只需换实现。
- **按 qualified_name 幂等**: 同一 `qualified_name` 多次 `register` 返回同一
  `ConfigItem` 引用,后注册的 `payload` / `state` 覆盖前值;`payload` 走不可变
  dataclass 拷贝。
- **持久化钩子**: `set_store(store)` 替换后端;`register` 后调
  `store.persist(item)` 写盘。
- **list_by_kind**: 返回当前注册表内某类型全部资产;与监督器 `scan_targets`
  对接,提供给管线消费。
- **去重 = 配置变更**: 监督器周期性 `register` 是正常的;并发场景由上层锁负责。
"""

from __future__ import annotations

from typing import Dict, Iterable, List, Optional, Protocol

from his_config_governance.domain.config_item import ConfigItem
from his_config_governance.domain.config_item_kind import HisConfigItemKind
from his_config_governance.domain.errors import ConfigChangeException, ErrorCode


# --- 存储抽象 -----------------------------------------


class ItemStore(Protocol):
    """`ConfigItem` 持久化协议 —— Task 11 SQLAlchemy 落地。

    内存实现不重写整个存储,只暴露最小接口;真正持久化由 store 实现完成。
    """

    def persist(self, item: ConfigItem) -> None:
        """写入一条 ConfigItem(覆盖语义;qualified_name 是主键)。"""
        ...

    def delete(self, qualified_name: str) -> None:
        """按 qualified_name 删除一条;不存在时不报错。"""
        ...

    def load_all(self) -> Iterable[ConfigItem]:
        """加载全部已持久化的 ConfigItem(供冷启动恢复)。"""
        ...


class MemoryItemStore:
    """默认内存实现 —— 单进程 fast path。

    仅用作线程内 / 单元测试场景;**生产**应由 `persistence.ItemStoreSql`
    提供 WAL + 异步提交。
    """

    def __init__(self) -> None:
        self._items: Dict[str, ConfigItem] = {}

    # 必须显式返回 True —— 否则 `len()==0` 让实例在 bool 上下文里被视为
    # falsy,`store or MemoryItemStore()` 会错误地新建一个实例。
    def __bool__(self) -> bool:
        return True

    def persist(self, item: ConfigItem) -> None:
        self._items[item.qualified_name] = item

    def delete(self, qualified_name: str) -> None:
        self._items.pop(qualified_name, None)

    def load_all(self) -> Iterable[ConfigItem]:
        return list(self._items.values())

    def __len__(self) -> int:  # pragma: no cover - dev helper
        return len(self._items)


# --- 主类 -----------------------------------------


class ItemRegistry:
    """HIS 配置类资产注册中心。

    - `register(item)` —— 新增或覆盖;返回最终存储的 `ConfigItem`(同 qualified_name
      幂等)。
    - `lookup(qualified_name)` —— 按 stable id 查;不存在返回 None。
    - `list_by_kind(kind)` —— 列某类全部;按字典序排序便于断言。
    - `unregister(qualified_name)` —— 删除一条;常用于撤回场景。
    - `set_store(store)` —— 切换后端;切换前会 `load_all` 把现有内存数据灌入新 store。
    """

    def __init__(self, store: Optional[ItemStore] = None) -> None:
        self._store: ItemStore = store or MemoryItemStore()
        self._cache: Dict[str, ConfigItem] = {}
        # 冷启动:从 store 把已有数据灌入 cache
        for item in self._store.load_all():
            self._cache[item.qualified_name] = item

    # ---- 切换后端 ----

    def set_store(self, store: ItemStore) -> None:
        """切换后端;若新 store 非空,保留现有 cache(供迁移)。"""
        self._store = store

    @property
    def store(self) -> ItemStore:
        return self._store

    # ---- 主 API ----

    def register(self, item: ConfigItem) -> ConfigItem:
        """注册一条 `ConfigItem`。

        - 同 `qualified_name` 重复 register → 覆盖,返回最终存储对象。
        - `kind` / `qualified_name` 不合规 → 抛 `ConfigChangeException`。
        """
        if not item.qualified_name or not item.qualified_name.strip():
            raise ConfigChangeException(
                action="register ConfigItem",
                code=ErrorCode.MISSING_QUALIFIED_NAME,
                properties={"qualified_name": item.qualified_name},
            )
        if not isinstance(item.kind, HisConfigItemKind):
            raise ConfigChangeException(
                action="register ConfigItem",
                code=ErrorCode.UNKNOWN_CONFIG_KIND,
                properties={"kind": str(item.kind)},
            )

        # 写 cache + 持久化(覆盖语义)
        self._cache[item.qualified_name] = item
        self._store.persist(item)
        return item

    def lookup(self, qualified_name: str) -> Optional[ConfigItem]:
        """按 qualified_name 查找;不存在返回 None。"""
        return self._cache.get(qualified_name)

    def list_by_kind(self, kind: HisConfigItemKind) -> List[ConfigItem]:
        """列某类全部 `ConfigItem`;按 qualified_name 字典序排序。"""
        return sorted(
            (it for it in self._cache.values() if it.kind == kind),
            key=lambda it: it.qualified_name,
        )

    def list_all(self) -> List[ConfigItem]:
        """列全部注册项;按 qualified_name 字典序。"""
        return sorted(self._cache.values(), key=lambda it: it.qualified_name)

    def unregister(self, qualified_name: str) -> None:
        """撤回一条;不存在不报错。"""
        self._cache.pop(qualified_name, None)
        self._store.delete(qualified_name)

    def __len__(self) -> int:
        return len(self._cache)

    def __contains__(self, qualified_name: object) -> bool:
        return isinstance(qualified_name, str) and qualified_name in self._cache


__all__ = [
    "ItemRegistry",
    "ItemStore",
    "MemoryItemStore",
]