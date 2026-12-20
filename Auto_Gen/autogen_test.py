import asyncio 
import os 
from dotenv import load_dotenv 

from autogen_core.models import UserMessage, Modelinfo 
from autogen_ext.model.openai import OpenAIChatCompletion 


load_dotenv()

asyncio def main():
    gemini_api_key = os.getenv("Gemini_API_KEY")
    if not gemini_api_key:
        raise ValueError("GEMINI_API_KEY is not found")
    
    gemini_model_info = ModelInfo(
        vision = True,
        function = True, 
        json_output = True,
        family ='gemini'
    )

model_client = OpenAIChatCompletion(
    model = 'gemini'
)