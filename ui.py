"""Small helpers for the page layout + right-to-left support for Arabic."""
import streamlit as st

from i18n import lang

PRIMARY = "#1F6FB2"

# lma el lo3'a 3araby nqlb el safha mn el yemen lel yasar, bs el jadawel wel charts tdl LTR
RTL_CSS = """
<style>
[data-testid="stAppViewContainer"], [data-testid="stSidebar"] { direction: rtl; }
.stMarkdown, .stCaption, label, h1, h2, h3, h4, p, li, [data-testid="stMetric"] { text-align: right; }
[data-testid="stDataFrame"], [data-testid="stJson"], [data-testid="stVegaLiteChart"],
[data-testid="stArrowVegaLiteChart"], code, pre { direction: ltr; text-align: left; }
.stRadio label, .stCheckbox label { gap: .4rem; }
</style>
"""


def apply_style():
    if lang() == "ar":
        st.markdown(RTL_CSS, unsafe_allow_html=True)


def page_title(title, subtitle=""):
    st.title(title)
    if subtitle:
        st.caption(subtitle)


def section(title):
    st.markdown(f"**{title}**")


def task_desc(text):
    st.caption(text)
