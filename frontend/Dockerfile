# for Python-related Dockerfile instructions, see
# https://gitlab.inf.unibz.it/rtbdp/resources/docker/-/tree/2022-2023/compose-example-3/server-python

FROM python:3.9-slim-bullseye

# On aarch64 (e.g., Apple ARM CPU), pip install confluent_kafka requires compiling some C code
# using librdkafka, so we need GCC and v2.0.2 of librdkafka that is not yet available as DEB
# package and has thus to be built from sources (which requires installing additional packages).
# See https://github.com/confluentinc/confluent-kafka-python/issues/1326#issuecomment-1228852754
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        git gcc g++ make libssl-dev liblz4-dev libzstd-dev \
        zlib1g-dev libsasl2-dev libcurlpp-dev rapidjson-dev && \
    cd /tmp && git clone https://github.com/edenhill/librdkafka.git && \
    cd librdkafka && git checkout tags/v2.0.2 && \
    ./configure --prefix=/usr && make && make install && \
    cd ../ && rm -rf librdkafka

# Usual Dockerfile instructions for a Python application
WORKDIR /app
COPY requirements.txt .
RUN pip install -U pip && \
    pip install -r requirements.txt
COPY . .
ENTRYPOINT [ "streamlit", "run", "frontend.py" ]
