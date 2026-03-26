"""
LLM client — Claude API wrapper.

IMPORTANT: identical prompt template used for both bad and good pipeline answers.
Only the retrieved context chunks differ. This ensures a fair comparison.
"""
from __future__ import annotations

from dataclasses import dataclass

import anthropic
import structlog

log = structlog.get_logger()

MODEL = "claude-sonnet-4-6"

PROMPT_TEMPLATE = """You are a helpful technical assistant. Answer the question using ONLY the provided context.
If the context does not contain enough information, say so clearly.

Context:
{context}

Question: {question}

Answer:"""


@dataclass
class AnswerResult:
    text: str
    tokens_used: int
    model: str


class LLMClient:
    def __init__(self, api_key: str) -> None:
        self._client = anthropic.Anthropic(api_key=api_key)

    def answer(self, question: str, context_chunks: list[str]) -> AnswerResult:
        """
        Build prompt from context_chunks + question using PROMPT_TEMPLATE.
        Call Claude API. Return AnswerResult with text, token usage, model name.
        """
        context = "\n\n".join(context_chunks) if context_chunks else "No context available."
        prompt = PROMPT_TEMPLATE.format(context=context, question=question)

        response = self._client.messages.create(
            model=MODEL,
            max_tokens=1024,
            messages=[{"role": "user", "content": prompt}],
        )

        text = response.content[0].text
        tokens_used = response.usage.input_tokens + response.usage.output_tokens

        log.info(
            "llm_client.answered",
            model=MODEL,
            tokens_used=tokens_used,
            question=question[:80],
        )

        return AnswerResult(text=text, tokens_used=tokens_used, model=MODEL)
