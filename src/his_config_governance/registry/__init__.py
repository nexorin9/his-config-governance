"""注册中心 —— 类型化资产注册 + 字段映射 + 监督器队列。

对外暴露:
- `ItemRegistry`: 按 `qualified_name` 注册 / 查询 / 列举 ConfigItem。
- `ItemStore` / `MemoryItemStore`: 存储抽象 + 内存默认实现(供 Task 11 切换 SQLAlchemy)。
- `ConfigFieldMapping` / `FieldMappingRegistry`: 字段映射(parent/child + 子系统)。
- `CatalogTarget` / `CatalogTargetState`: 监督器队列对象 + 内部状态枚举。
"""

from his_config_governance.registry.catalog_target import (
    CatalogTarget,
    CatalogTargetState,
)
from his_config_governance.registry.field_mapping import (
    ConfigFieldMapping,
    FieldMappingRegistry,
)
from his_config_governance.registry.item_registry import (
    ItemRegistry,
    ItemStore,
    MemoryItemStore,
)

__all__ = [
    # item registry
    "ItemRegistry",
    "ItemStore",
    "MemoryItemStore",
    # field mapping
    "ConfigFieldMapping",
    "FieldMappingRegistry",
    # catalog target
    "CatalogTarget",
    "CatalogTargetState",
]