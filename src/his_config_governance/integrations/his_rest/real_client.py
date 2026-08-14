"""HIS / 医保 / 接口 数据访问真实客户端 (Real Client)。

**重要 — 占位实现**:
- 本模块提供**接口形状**,**不**发起任何实际 HTTP 调用。
- 所有 fetch_* / verify_* 方法在调通之前应主动抛
  ``NotImplementedError`` (带接口契约说明) 以避免「悄悄连错系统」。
- 真实接入路径: 配置 ``HIS_BASE_URL`` + ``HIS_TOKEN``(参见 ``.env.example``),
  在编排层 ``cli`` 或 ``api`` 启动时把 ``real_client`` 接入管线替换
  ``stub_client``。

何时替换为真实实现:
1. 信息科在医院测试环境联调通过;
2. ``HIS_BASE_URL`` 可达(``GET /healthz`` 200 OK);
3. ``HIS_TOKEN`` 经医保办 / 信息科确认有效;
4. 契约字段在真实端已校验(``real_client_fetch.py`` 单元测试对接测试环境)。

**当前阶段**:
- ``RealClientNotImplementedError`` 区分「未实现」与「接口错误」,
  便于编排层识别是「产品未完成」还是「上游拒绝」。
- ``connectivity_probe`` 提供一个**离线探针**实现 — 尝试解析 ``HIS_BASE_URL``
  并核对 schema,但不发起真实请求,验证环境配置完整性。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from urllib.parse import urlparse

from his_config_governance.domain.errors import (
    ConfigChangeException,
    ErrorCode,
)


class RealClientNotImplementedError(ConfigChangeException):
    """真实接口客户端尚未实装。

    继承 ConfigChangeException,FFDC 五字段齐;``caught`` 字段标识
    "NotImplementedError via RealClientNotImplementedError"。
    """


# ---------------------------------------------------------------------------
# 配置 (从环境变量读,便于 .env.example 占位接入)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RealClientConfig:
    """真实客户端配置: base_url + token + 健康检查超时。

    Attributes:
        his_base_url: HIS 接口基础 URL(占位 ``https://example.local``)。
        his_token: 接入令牌(Bearer);空字符串表示未配置。
        medicare_base_url: 医保平台接口基础 URL。
        medicare_token: 医保平台接入令牌;空字符串表示未配置。
        request_timeout_seconds: 健康探针超时(秒)。
        last_configured_at: 配置初始化时间(UTC ISO 8601),用于审计。
    """

    his_base_url: str
    his_token: str
    medicare_base_url: str
    medicare_token: str
    request_timeout_seconds: float = 5.0
    last_configured_at: str = ""

    def __post_init__(self) -> None:
        # 冻结字段不能用 ``self.x = ...`` 改,这里只校验;不修改对象。
        # 容许空字符串/纯未配置状态 — 由 ``is_fully_configured()`` / ``connectivity_probe()``
        # 判定;此处只校验类型。
        if not isinstance(self.his_base_url, str):
            raise RealClientNotImplementedError(
                action="RealClientConfig.__post_init__",
                code=ErrorCode.CONTRACT_LOAD_FAILED,
                properties={"reason": "his_base_url_not_string", "type": type(self.his_base_url).__name__},
            )
        if not isinstance(self.request_timeout_seconds, (int, float)) or self.request_timeout_seconds <= 0:
            raise RealClientNotImplementedError(
                action="RealClientConfig.__post_init__",
                code=ErrorCode.CONTRACT_LOAD_FAILED,
                properties={"reason": "timeout_invalid", "value": self.request_timeout_seconds},
            )

    @classmethod
    def from_env(cls, env: Optional[Dict[str, str]] = None) -> "RealClientConfig":
        """从环境变量构造(允许测试注入 env dict)。"""
        import os

        src = env if env is not None else os.environ
        return cls(
            his_base_url=src.get("HIS_BASE_URL", "").strip(),
            his_token=src.get("HIS_TOKEN", "").strip(),
            medicare_base_url=src.get("MEDICARE_BASE_URL", "").strip(),
            medicare_token=src.get("MEDICARE_TOKEN", "").strip(),
            request_timeout_seconds=float(src.get("HIS_REQUEST_TIMEOUT_SECONDS", "5") or 5),
            last_configured_at=datetime.now(tz=timezone.utc).isoformat(),
        )

    def is_fully_configured(self) -> bool:
        """是否所有必填项都已配置。空字符串 / 纯 placeholder 视为未配置。"""
        placeholder_re = re.compile(r"^(https?://)?example\.|placeholder|change-me|<.*>$", re.IGNORECASE)
        return bool(
            self.his_base_url
            and not placeholder_re.match(self.his_base_url)
            and self.his_token
            and not placeholder_re.match(self.his_token)
            and self.medicare_base_url
            and not placeholder_re.match(self.medicare_base_url)
            and self.medicare_token
            and not placeholder_re.match(self.medicare_token)
        )


# ---------------------------------------------------------------------------
# 健康探针 (离线版): 校验 URL 形态 + token 形态,不发起真实请求
# ---------------------------------------------------------------------------


_URL_RE = re.compile(r"^https?://[A-Za-z0-9_.-]+(?::\d+)?(?:/[A-Za-z0-9_./?&=%-]*)?$")


def parse_endpoint(endpoint: str) -> Dict[str, str]:
    """把 endpoint URL 解析为 components。非法 URL 抛 ``RealClientNotImplementedError``。"""
    if not isinstance(endpoint, str) or not endpoint:
        raise RealClientNotImplementedError(
            action="parse_endpoint",
            code=ErrorCode.HIS_INTERFACE_UNREACHABLE,
            properties={"reason": "endpoint_empty", "endpoint": str(endpoint)},
        )
    if not _URL_RE.match(endpoint):
        raise RealClientNotImplementedError(
            action="parse_endpoint",
            code=ErrorCode.HIS_INTERFACE_UNREACHABLE,
            properties={"reason": "endpoint_malformed", "endpoint": endpoint},
        )
    parsed = urlparse(endpoint)
    return {
        "scheme": parsed.scheme,
        "host": parsed.hostname or "",
        "port": str(parsed.port) if parsed.port else "",
        "path": parsed.path,
    }


def connectivity_probe(config: RealClientConfig) -> Dict[str, Any]:
    """离线健康探针:校验 ``HIS_BASE_URL`` / ``MEDICARE_BASE_URL`` 形态 + 必填项。

    返回:
        {
          "configured": bool,            # 是否所有必填项都已配置
          "his_endpoint_valid": bool,    # HIS_BASE_URL 形态 OK
          "medicare_endpoint_valid": bool,
          "his_token_present": bool,
          "medicare_token_present": bool,
          "probed_at": str (ISO 8601),
          "note": str,
        }
    """
    probed_at = datetime.now(tz=timezone.utc).isoformat()
    his_ok = False
    med_ok = False
    his_token_present = bool(config.his_token)
    med_token_present = bool(config.medicare_token)
    if config.his_base_url:
        try:
            parse_endpoint(config.his_base_url)
            his_ok = True
        except ConfigChangeException:
            his_ok = False
    if config.medicare_base_url:
        try:
            parse_endpoint(config.medicare_base_url)
            med_ok = True
        except ConfigChangeException:
            med_ok = False

    return {
        "configured": config.is_fully_configured(),
        "his_endpoint_valid": his_ok,
        "medicare_endpoint_valid": med_ok,
        "his_token_present": his_token_present,
        "medicare_token_present": med_token_present,
        "probed_at": probed_at,
        "note": "offline_probe_only_no_http_call_made",
    }


# ---------------------------------------------------------------------------
# 真实客户端接口形状(NotImplementedError 占位 — 接口文档)
# ---------------------------------------------------------------------------


@dataclass
class RealHisClient:
    """真实 HIS 客户端的接口形状。

    所有 fetch_* / verify_* 接口**当前阶段不实装**,调通路径:
    - ``stub_client`` 提供 CSV/SQLite 实现 + 本地脱敏样例;
    - ``real_client`` 在生产环境被替换 — 业务层只调统一接口。
    """

    config: RealClientConfig

    # ------ 接口契约 ------
    # 返回值结构对齐 contracts/*.json 的 ``example_payload``。
    # 真实实现时:
    #   1. 调 ``requests.get(self.config.his_base_url + "/price-items/" + item_code,
    #                         headers={"Authorization": "Bearer " + self.config.his_token},
    #                         timeout=self.config.request_timeout_seconds)``
    #   2. 检查 HTTP 200 + Content-Type: application/json
    #   3. 解析 JSON 并按 ``validate_against_contract("PRICE", ...)`` 校验
    #   4. 失败抛 HIS_UNREACHABLE / MEDICARE_UNREACHABLE FFDC(由全局错误体系捕获)

    def fetch_price_item(self, item_code: str) -> Dict[str, Any]:
        """获取价格项。

        Args:
            item_code: 价表项编码(对应 ConfigItem.qualified_name)。

        Returns:
            ``contracts/price_items.json`` 的 ``example_payload`` 形态。

        Raises:
            RealClientNotImplementedError: 接口尚未实装;生产环境需替换为真实 HTTP 客户端。
            ConfigChangeException(HIS_UNREACHABLE): 真实实现时,网络失败或上游拒绝。
        """
        raise RealClientNotImplementedError(
            action="RealHisClient.fetch_price_item",
            code=ErrorCode.HIS_INTERFACE_UNREACHABLE,
            properties={
                "reason": "real_client_not_implemented",
                "item_code": item_code,
                "expected_contract": "price_items.json",
                "to_implement": (
                    "GET {base}/price-items/{item_code} "
                    "Authorization: Bearer {token}"
                ),
                "his_base_url": self.config.his_base_url,
            },
        )

    def fetch_mapping_item(self, his_code: str) -> Dict[str, Any]:
        """获取医保对码项。

        Args:
            his_code: HIS 项目编码。

        Returns:
            ``contracts/mapping_items.json`` 的 ``example_payload`` 形态。

        Raises:
            RealClientNotImplementedError: 接口尚未实装。
        """
        raise RealClientNotImplementedError(
            action="RealHisClient.fetch_mapping_item",
            code=ErrorCode.MEDICARE_INTERFACE_UNREACHABLE,
            properties={
                "reason": "real_client_not_implemented",
                "his_code": his_code,
                "expected_contract": "mapping_items.json",
                "to_implement": (
                    "GET {medicare_base}/mapping/{his_code} "
                    "Authorization: Bearer {token}"
                ),
                "medicare_base_url": self.config.medicare_base_url,
            },
        )

    def verify_interface(self, interface_id: str) -> Dict[str, Any]:
        """校验外部接口元数据有效性。

        Args:
            interface_id: 接口标识。

        Returns:
            ``contracts/interface_items.json`` 的 ``example_payload`` 形态。

        Raises:
            RealClientNotImplementedError: 接口尚未实装。
        """
        raise RealClientNotImplementedError(
            action="RealHisClient.verify_interface",
            code=ErrorCode.HIS_INTERFACE_UNREACHABLE,
            properties={
                "reason": "real_client_not_implemented",
                "interface_id": interface_id,
                "expected_contract": "interface_items.json",
                "to_implement": (
                    "GET {base}/interfaces/{interface_id}/verify "
                    "Authorization: Bearer {token}"
                ),
                "his_base_url": self.config.his_base_url,
            },
        )


__all__ = [
    "RealClientConfig",
    "RealClientNotImplementedError",
    "RealHisClient",
    "connectivity_probe",
    "parse_endpoint",
]
