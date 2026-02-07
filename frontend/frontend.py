#!/usr/bin/env python

import streamlit as st
import time
import plotly.express as px
import matplotlib.pyplot as plt
from argparse import ArgumentParser
from itertools import count
from dateutil.tz import gettz
from provider import DataProvider
from streamlit_javascript import st_javascript



# Parse command line options (the ones after '--' are passed by streamlit to the script being run)
parser = ArgumentParser(description='Streamlit based frontend displaying No2 in Bozen area (syntax: streamlit run frontend.py -- ...args...)')
parser.add_argument('--bootstrap-servers', default='localhost:29092', help='bootstrap servers', type=str)
args = parser.parse_args()

# Configure webpage (has to be the first streamlit instruction called in the script)
st.set_page_config(layout="wide", page_title="No2 Bozen")

# Further customization via CSS injection (here we reduce the top padding)
st.markdown("<style>.appview-container .main .block-container{ padding-top: 2em; }</style>", unsafe_allow_html=True)

# Define a function that starts the DataProvider object/thread, and mark its result as globally cached
# (there will be only one object instance running for the whole application)
@st.cache_resource
def get_data_provider():
    provider = DataProvider(args.bootstrap_servers)
    provider.run()
    return provider

# Get the DataProvider
provider = get_data_provider()

# Get the browser timezone (see https://discuss.streamlit.io/t/determine-users-local-timezone/24074)
tz_js = st_javascript("""await (async () => Intl.DateTimeFormat().resolvedOptions().timeZone)()""")
tz = gettz(tz_js) if isinstance(tz_js, str) else None

# Define and layout the main UI Elements
st.title("No2 Bozen distribution")

st.write("This application use real time station mesurment \
         from [Open Data Hub (ODH)](https://opendatahub.it) combining Spark with Kafka \
          to display real-time information about No2 distribution in the comunality of Bozen (Italy).\
         [GitLab](https://gitlab.inf.unibz.it/Thomas.Borsani/rtbd-no2-bozen)")

tab_stat, tab_map = st.tabs(["📈 Station level data", "🗺️ Interpolatino map"])

with tab_stat:
    st.header("Station level data")
    col1, col2, col3,col4 = st.columns(4)
    col1 = col1.empty()
    col2 = col2.empty()
    col3 = col3.empty()
    col4 = col4.empty()
    with st.container():
        left_column, right_column = st.columns([.3,.7], gap="large")
        left_column.caption("NO2 distribution:")
        right_column.caption("NO2 level:")
        no2_violin = left_column.empty()
        no2_plot = right_column.empty()

with tab_map:
   st.header("Interpolatino map usin Regression-Kriging")
   maps_plot = st.empty()
   with st.container():
       left_metric, right_metric = st.columns([.5,.5], gap="large")
       metrics_rk = left_metric.empty()
       metrics_RegressionScore = right_metric.empty()





# Update the UI every 5.0 seconds, every time getting updated data from the DataProvider
for i in count():

    # Get names and prices of all currencies
    df_no2 = provider.get_no2()
    df_latest_no2=provider.get_latest_no2(df_no2)
    df_meteo = provider.get_latest_meteo()
    df_maps = provider.get_map()
    df_metrics = provider.get_model_performance_metrics()

    # Display currency prices in a table
    fig = px.violin(df_latest_no2, y="no2", box=True, # draw box plot inside the violin
                points='all', # can be 'outliers', or False
               )
    no2_violin.plotly_chart(fig, use_container_width=True)

    # Plot candles and ema indicators in a chart
    fig = px.line(df_no2, y="no2", x="ts",color="station",markers="valutype",template='none')
    no2_plot.plotly_chart(fig, use_container_width=True)

    #display meteorological data
    col1.metric("Temperature (°C)", df_meteo["average_temerature"])
    col2.metric("Wind (m/s)", df_meteo["average_wind_speed"])
    col3.metric("Humidity (%)", df_meteo["average_air_humidity"])
    col4.metric("Pressure (hPa)",df_meteo["average_pressure"])

    #display maps
    figm, ax = plt.subplots(figsize=(10, 5))
    df_maps.plot(column='m_pk',ax=ax,
        aspect = "equal",
        #scheme="BoxPlot",
        cmap="viridis",#vmin=-4, vmax=4,
        legend=True,
        legend_kwds={"orientation" : "horizontal"}
        )
    maps_plot.pyplot(figm,use_container_width=True)

    #display metrics
    fig_rk = px.line(df_metrics, y="RKscore", x="timestamp",markers=True,template='none')
    metrics_rk.plotly_chart(fig_rk, use_container_width=True)

    fig_RS = px.line(df_metrics, y="RegressionScore", x="timestamp",markers=True,template='none')
    metrics_RegressionScore.plotly_chart(fig_RS, use_container_width=True)

    # Pause before next UI refresh iteration
    time.sleep(1.0)
