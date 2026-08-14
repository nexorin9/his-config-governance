"""HIS 配置接入与治理系统。

子系统: HIS（聚焦：价格字典 / 医保对码 / 套餐 / 接口）。
方法族: 类型化注册 + 顺序治理管线 + 周期/事件监督 + 审计五要素。
交付形态: Python FastAPI + Click CLI + Markdown/JSON/CSV 报告。
集成面: CSV / SQLite 替身 + 真实 HIS / 医保 REST 接口契约（占位不实连）。
"""

__version__ = "0.1.0"
__all__ = ["__version__"]
