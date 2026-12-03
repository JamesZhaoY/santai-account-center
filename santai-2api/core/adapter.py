"""2API 适配器抽象基类 (BaseToApiAdapter)。

所有具体站点/上游适配器必须继承此类，并实现统一的生命周期与流式传输接口。
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, AsyncGenerator, Dict, List, Optional
from core.openai_schema import (
    ChatCompletionRequest,
    ChatCompletionResponse,
    ImageGenerationRequest,
    ImageGenerationResponse,
)


class BaseToApiAdapter(ABC):
    """通用 2API 上游适配器基类。"""

    name: str = "base"
    models: List[str] = ["default"]
    is_account_required: bool = True  # 若为 False (如 DuckDuckGo)，允许账号池为空免登直跑
    supports_native_tools: bool = False  # 若上游原生支持 tools/tool_calls，置 True 跳过提示词工具注入

    def __init__(self, config: Optional[Dict[str, Any]] = None):
        self.config = config or {}

    async def list_models(self) -> List[str]:
        """返回适配器支持的模型列表。"""
        return self.models

    @abstractmethod
    async def chat_completion(
        self,
        request: ChatCompletionRequest,
        account: Any,
    ) -> ChatCompletionResponse:
        """非流式对话补全。

        Args:
            request: 标准 OpenAI 请求对象
            account: 当前分派的账号实体 (含 token、cookie、粘性 proxy 等)

        Returns:
            ChatCompletionResponse
        """
        raise NotImplementedError

    @abstractmethod
    async def stream_chat_completion(
        self,
        request: ChatCompletionRequest,
        account: Any,
    ) -> AsyncGenerator[str, None]:
        """流式对话补全，生成符合 SSE 规范的数据帧。

        Args:
            request: 标准 OpenAI 请求对象
            account: 当前分派的账号实体

        Yields:
            str: 格式化后的 SSE 字符串 (如 `data: {...}\n\n` 或 `data: [DONE]\n\n`)
        """
        raise NotImplementedError

    async def refresh_account(self, account: Any) -> bool:
        """当 Token/Cookie 过期 (401) 时触发的自动无感换票钩子。

        Default returns False (不支持或换票失败)。实现类可重写。
        """
        return False

    async def image_generation(
        self,
        request: ImageGenerationRequest,
        account: Any,
    ) -> ImageGenerationResponse:
        """图片生成接口 (/v1/images/generations)。"""
        raise NotImplementedError(f"适配器 {self.name} 尚未实现图像生成能力")

    async def check_health(self) -> Dict[str, Any]:
        """健康自检，返回状态信息字典。"""
        return {"status": "ok", "provider": self.name}
