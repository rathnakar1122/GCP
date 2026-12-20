import streamlit as st 
from ollama import Client 

client = Client(host="http://localhost:11434")

st.set_page_config(
    page_title= "custome LLm moder by Rathnakar --ollama ",
    layout = 'centered'
    
    
)

st.title("Mr Rathnakar Kammammapti - Ollama LLM model")

prompt = st.text_area("Enter your prompt here:", height = 200)
if st.button("Generate Response"):
    if prompt.strip() == 'deepseek-r1:1.b':
        st.warning("Please enter a valid prompt.")
    else:
        with st.spinner("Thinking..."):
            response = client.chat(
                model="deepseek-r1:1.5b",
                messages=[
                    {"role": "user", "content": prompt}
                ]
            )

            st.success("Response Generated!")
            st.write(response["message"]["content"])
            
            