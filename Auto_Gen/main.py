import asyncio
import os

from autogen_agentchat.agents import AssistantAgent
from autogen_core.models import ModelInfo
from autogen_ext.models.openai import OpenAIChatCompletionClient
from dotenv import load_dotenv

load_dotenv()


def add(a: int, b: int) -> int:
    """Add two numbers."""
    return a + b


async def main():
    gemini_api_key = os.getenv("GEMINI_API_KEY")
    if not gemini_api_key:
        raise ValueError("GEMINI_API_KEY is not found")

    model_client = OpenAIChatCompletionClient(
        model="gemini-3.5-flash-lite",
        api_key=gemini_api_key,
        base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
        model_info=ModelInfo(
            vision=True,
            function_calling=True,
            json_output=True,
            structured_output=True,
            family="gemini",
        ),
        timeout=30,
        max_retries=1,
    )

    agent = AssistantAgent(
        name="math_helper",
        model_client=model_client,
        tools=[add],
        system_message="You are a helpful maths assistant. Use the add tool for addition.",
    )

    try:
        result = await agent.run(task="What is 25 + 17?")
        for message in result.messages:
            print(f"{type(message).__name__}: {message.content}")
    finally:
        await model_client.close()


if __name__ == "__main__":
    asyncio.run(main())
