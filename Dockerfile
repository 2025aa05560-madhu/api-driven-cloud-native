# Runtime image for the pipeline. The code itself is pulled from GitHub by Prefect
# at the start of each run, so this image only needs Python, git and the libraries.
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/prefect
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

ENV MPLBACKEND=Agg
