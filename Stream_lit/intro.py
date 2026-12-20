import streamlit as st

st.title("My Streamlit App Created by Prakash Senapathi")

st.write("Welcome! This app calculates the area of a rectangle.")

st.header("Select the length and width")

length = st.slider("Select Length", 0, 50, 5)
width = st.slider("Select Width", 0, 50, 5)

area = length * width

st.subheader("Result")
st.write(f"Length: **{length}**")
st.write(f"Width: **{width}**")
st.write(f"The area of the rectangle is **{area}** square units.")