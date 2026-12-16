# Image: abacosamples/py3_func_v3
# Tags built from this file: py3.12 and 26Q4.0-py3.12, on abacosamples/py3_base_v3 of the same tag.
# cloudpickle (from the base image) only loads functions pickled on the same Python minor
# version, so each Python gets its own tag; the older tags (latest: python 3.7) are left as they are.
ARG BASE_TAG=py3.12
FROM abacosamples/py3_base_v3:${BASE_TAG}

ADD call_f.py /call_f.py

COPY testdata /usr/local/testdata

CMD ["python", "/call_f.py"]
