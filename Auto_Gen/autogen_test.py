import asyncio
import os
from autogen_core.models import ModelInfo, UserMessage
from autogen_ext.models.openai import OpenAIChatCompletionClient
from dotenv import load_dotenv


load_dotenv()

async def main():
    gemini_api_key = os.getenv("GEMINI_API_KEY")
    if not gemini_api_key:
        raise ValueError("GEMINI_API_KEY is not found")
    
    gemini_model_info = ModelInfo(
        vision=True,
        function_calling=True,
        json_output=True,
        structured_output=True,
        family="gemini",
    )
    
    model_client = OpenAIChatCompletionClient(
        model="gemini-3.5-flash-lite",
        api_key=gemini_api_key,
        base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
        model_info=gemini_model_info,
        timeout=30,
        max_retries=1,
    )
    
    try:
        response = await model_client.create(
            [UserMessage(content="What is the capital of India?", source="user")]
        )
        print(response.content)
    finally:
        await model_client.close()
        
if __name__ == "__main__":
    asyncio.run(main())
