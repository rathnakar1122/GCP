import streamlit as st
import pandas as pd

st.write("""
# My First Streamlit App

Hello, World!
""")

# Read the CSV file
df = pd.read_csv("my_data.csv")

# Display the data
st.write(df)

# Display the line chart
st.line_chart(df)