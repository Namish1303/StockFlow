"""OpenAI-compatible LLM client for free-tier APIs (Groq, OpenRouter, etc.)."""

import json
import os
from typing import Literal

import httpx
from pydantic import BaseModel, Field, ValidationError


class LLMConfigurationError(RuntimeError):
    """Raised when required LLM settings are missing or unconfigured."""


class LLMRequestError(RuntimeError):
    """Raised when the LLM API call fails or returns invalid output."""


RiskLevel = Literal["CRITICAL", "HIGH", "MEDIUM", "LOW"]


class ProductRiskAssessment(BaseModel):
    """Risk evaluation for a single product."""

    product_id: str
    risk_level: RiskLevel
    rank: int = Field(ge=1)
    reason: str
    recommended_action: str


class StockoutLLMOutput(BaseModel):
    """Validated JSON structure expected from the LLM."""

    next_stockout_product: str | None = None
    risk_level: Literal["CRITICAL", "HIGH", "MEDIUM", "LOW", "NONE"]
    summary: str
    recommended_action: str
    ranked_products: list[ProductRiskAssessment] = Field(default_factory=list)


SYSTEM_PROMPT = """You are an inventory stockout analyst for an e-commerce retail system.
You will receive a JSON array of products with their exact current inventory and demand metrics.

Rules:
1. Base every number and product_id strictly on the input JSON. Never invent products or quantities.
2. Predict which single product is most likely to go out of stock next (`next_stockout_product`), or null if no products exist.
3. Prioritize products with available_quantity == 0, rejected_orders > 0, lowest estimated_hours_remaining, lowest available_quantity, and highest recent demand velocity.
4. Return ONLY valid JSON matching this exact schema:
{
  "next_stockout_product": "<product_id or null>",
  "risk_level": "CRITICAL | HIGH | MEDIUM | LOW | NONE",
  "summary": "<concise 1-2 sentence explanation citing exact numbers>",
  "recommended_action": "<concise restock action>",
  "ranked_products": [
    {
      "product_id": "<product_id>",
      "risk_level": "CRITICAL | HIGH | MEDIUM | LOW",
      "rank": 1,
      "reason": "<brief reason>",
      "recommended_action": "<brief action>"
    }
  ]
}"""


def _strip_code_fences(raw_text: str) -> str:
    """Remove optional Markdown ```json fences around model output."""
    text = raw_text.strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    return text


def _get_llm_config() -> tuple[str, str, str, float]:
    """Read and validate LLM connection settings from environment variables."""
    base_url = os.getenv("LLM_BASE_URL", "https://api.groq.com/openai/v1").strip().rstrip("/")
    api_key = os.getenv("LLM_API_KEY", "").strip()
    model = os.getenv("LLM_MODEL", "llama-3.1-8b-instant").strip()
    timeout_raw = os.getenv("LLM_TIMEOUT_SECONDS", "15").strip()

    if not api_key or api_key == "your_free_api_key_here":
        raise LLMConfigurationError(
            "LLM_API_KEY is not configured. Copy .env.example to .env and set your free Groq or OpenRouter API key."
        )
    if not base_url:
        raise LLMConfigurationError("LLM_BASE_URL must not be empty.")
    if not model:
        raise LLMConfigurationError("LLM_MODEL must not be empty.")
    try:
        timeout = float(timeout_raw)
    except ValueError as error:
        raise LLMConfigurationError(f"Invalid LLM_TIMEOUT_SECONDS: {timeout_raw}") from error

    return base_url, api_key, model, max(timeout, 1.0)


def request_stockout_prediction(
    metrics_snapshot: list[dict[str, object]],
    *,
    http_client: httpx.Client | None = None,
) -> tuple[StockoutLLMOutput, str]:
    """Call an OpenAI-compatible chat completions endpoint and validate the JSON result."""
    base_url, api_key, model, timeout = _get_llm_config()
    endpoint = f"{base_url}/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    user_prompt = (
        "Analyze the following product inventory and demand metrics and predict which "
        "item will go out of stock next:\n"
        f"{json.dumps(metrics_snapshot, indent=2)}"
    )
    payload: dict[str, object] = {
        "model": model,
        "temperature": 0.1,
        "messages": [
            {"role": "system", "content": SYSTEM_PROMPT},
            {"role": "user", "content": user_prompt},
        ],
        "response_format": {"type": "json_object"},
    }

    def _post(body: dict[str, object]) -> httpx.Response:
        if http_client is not None:
            return http_client.post(endpoint, headers=headers, json=body, timeout=timeout)
        with httpx.Client(timeout=timeout) as client:
            return client.post(endpoint, headers=headers, json=body)

    try:
        response = _post(payload)
        if response.status_code == 400 and "response_format" in response.text:
            # Some free OpenRouter models reject response_format; retry with prompt-only JSON.
            fallback_payload = dict(payload)
            fallback_payload.pop("response_format", None)
            response = _post(fallback_payload)
        response.raise_for_status()
    except httpx.TimeoutException as error:
        raise LLMRequestError(f"LLM API timed out after {timeout}s") from error
    except httpx.HTTPStatusError as error:
        detail = error.response.text[:300]
        raise LLMRequestError(
            f"LLM API returned HTTP {error.response.status_code}: {detail}"
        ) from error
    except httpx.HTTPError as error:
        raise LLMRequestError(f"LLM API network error: {error}") from error

    try:
        body = response.json()
        content = body["choices"][0]["message"]["content"]
        if not isinstance(content, str):
            raise ValueError("LLM message content is not a string")
        parsed_json = json.loads(_strip_code_fences(content))
        validated = StockoutLLMOutput.model_validate(parsed_json)
    except (KeyError, IndexError, TypeError, ValueError, json.JSONDecodeError, ValidationError) as error:
        raise LLMRequestError(f"LLM returned invalid structured JSON: {error}") from error

    return validated, model
