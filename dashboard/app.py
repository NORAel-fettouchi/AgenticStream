import streamlit as st
from dashboard.data import fetch, API_URL

st.set_page_config(page_title="AgenticStream Dashboard", layout="wide")
st.title("AgenticStream Dashboard")

if "api_available" not in st.session_state:
    st.session_state.api_available = None


def _refresh():
    st.cache_data.clear()
    st.session_state.api_available = None


st.button("Refresh data", on_click=_refresh, key="refresh_data")


@st.cache_data(show_spinner=False)
def _fetch_cached(path):
    return fetch(path)


def _render_fetch(path, label, empty_msg):
    data, err = _fetch_cached(path)
    if err:
        if st.session_state.api_available is not False:
            st.session_state.api_available = False
        st.warning(f"API unavailable for {label}: {err}")
        return None
    st.session_state.api_available = True
    return data


def safe_len(data):
    return len(data) if isinstance(data, list) else 0


events = _render_fetch("/events?limit=1000", "events", "No events")
if events is not None:
    cols = st.columns(3)
    cols[0].metric("Events", safe_len(events))
    corr = _render_fetch("/correlations?limit=1000", "correlations", "No correlations")
    cols[1].metric("Correlations", safe_len(corr) if corr is not None else 0)
    preds = _render_fetch("/predictions?limit=1000", "predictions", "No predictions")
    cols[2].metric("Predictions", safe_len(preds) if preds is not None else 0)
else:
    cols = st.columns(3)
    cols[0].metric("Events", 0)
    cols[1].metric("Correlations", 0)
    cols[2].metric("Predictions", 0)

st.subheader("Recent Events")
if isinstance(events, list) and events:
    st.dataframe(events[:20])
else:
    st.info("No events")

st.subheader("Correlations")
corr, _ = _fetch_cached("/correlations?limit=20") if st.session_state.api_available is not False else (None, "API unavailable")
if isinstance(corr, list) and corr:
    st.dataframe(corr)
else:
    st.info("No correlations")

st.subheader("Predictions")
preds, _ = _fetch_cached("/predictions?limit=20") if st.session_state.api_available is not False else (None, "API unavailable")
if isinstance(preds, list) and preds:
    st.dataframe(preds)
else:
    st.info("No predictions")

st.subheader("Investigations")
invs, _ = _fetch_cached("/investigations?limit=20") if st.session_state.api_available is not False else (None, "API unavailable")
if isinstance(invs, list) and invs:
    st.dataframe(invs)
else:
    st.info("No investigations")

st.subheader("Decisions")
decs, _ = _fetch_cached("/decisions?limit=20") if st.session_state.api_available is not False else (None, "API unavailable")
if isinstance(decs, list) and decs:
    st.dataframe(decs)
else:
    st.info("No decisions")
