"""模型别名映射与回退降级引擎 (Model Router & Fallback Engine)。

参考 One-API / New-API 工业级实践，提供：
1. 模型别名重定向 (Model Aliases Mapping): 将客户端请求的通用名称 (如 gpt-4) 映射为适配器实际支持的模型名;
2. 大小写与连字符归一化 (Fuzzy Normalization);
3. 降级备选链解析 (Model Fallback Chain): 主模型不可用时提供降级选型建议。
"""

from __future__ import annotations

import re
from typing import Dict, List, Optional


class ModelRouter:
    """模型路由与别名解析器。"""

    def __init__(
        self,
        mapping: Optional[Dict[str, str]] = None,
        fallbacks: Optional[Dict[str, List[str]]] = None,
        default_model: Optional[str] = None,
    ):
        # 原始映射表
        self.mapping: Dict[str, str] = mapping or {}
        # 降级备用链表
        self.fallbacks: Dict[str, List[str]] = fallbacks or {}
        self.default_model = default_model

        # 构建不区分大小写与常见符号的快速查找字典
        self._normalized_mapping: Dict[str, str] = {
            self._normalize(k): v for k, v in self.mapping.items()
        }

    @staticmethod
    def _normalize(name: str) -> str:
        """去除空白、下划线、点号与斜杠并转为小写。"""
        return re.sub(r"[\s_./]+", "-", name.strip().lower())

    def resolve_model(
        self,
        requested_model: str,
        available_models: Optional[List[str]] = None,
    ) -> str:
        """将客户端请求的模型名转译为可执行的真实模型名。

        解析优先级:
        1. 精确匹配 mapping;
        2. 归一化模糊匹配 mapping;
        3. 若该模型已在 available_models 列表中，原样放行;
        4. 若不在可用列表，尝试查找其在 available_models 中的归一化匹配项;
        5. 若完全无命中且指定了 default_model，回退至 default_model;
        6. 兜底原样返回。
        """
        if not requested_model:
            return self.default_model or "auto"

        # 1. 精确匹配
        if requested_model in self.mapping:
            return self.mapping[requested_model]

        # 2. 归一化匹配 mapping
        norm_req = self._normalize(requested_model)
        if norm_req in self._normalized_mapping:
            return self._normalized_mapping[norm_req]

        # 3. 如果在可用列表中，直接放行
        if available_models:
            if requested_model in available_models:
                return requested_model
            # 4. 可用列表模糊对齐
            norm_available = {self._normalize(m): m for m in available_models}
            if norm_req in norm_available:
                return norm_available[norm_req]
            # 5. 若配置了 default_model 且原模型不存在
            if self.default_model and self.default_model in available_models:
                return self.default_model

        return requested_model

    def get_fallback_candidates(self, requested_model: str) -> List[str]:
        """获取指定模型的备选降级候选列表。"""
        if requested_model in self.fallbacks:
            return list(self.fallbacks[requested_model])
        norm_req = self._normalize(requested_model)
        for k, v in self.fallbacks.items():
            if self._normalize(k) == norm_req:
                return list(v)
        return []
