# Image: abacosamples/py3_base_v3
# Tags built from this file: py3.12 and 26Q4.0-py3.12. The older tags (latest: python 3.7 with a
# copied-in tapipy 0.3.2) are left as they are; see README.md.
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.13.15 /uv /usr/local/bin/uv
# pinned by `uv pip compile` (requirements.in -> requirements.txt): tapipy and cloudpickle
COPY requirements.txt /requirements.txt
RUN uv pip install --system --no-cache -r /requirements.txt
