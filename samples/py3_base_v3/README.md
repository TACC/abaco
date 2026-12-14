## Image: abacosamples/py3_base_v3 ##

Base image for Python 3 actors on Abaco v3. It has tapipy, whose `tapipy.actors` module gives an
actor its context and results:

  * `get_context()` - the message (`raw_message`, and `message_dict` when it parses as a dict),
    `execution_id`, `actor_id`, `actor_dbid`, `worker_id`, `username`, `state`, plus every
    `_abaco_*` environment variable (e.g. `_abaco_Content_Type`).
  * `get_binary_message()` - the body of an `application/octet-stream` message.
  * `send_python_result(obj)` / `send_bytes_result(b)` - return results to Abaco.
  * `get_client()` - a Tapis client, for actors registered with a token.

Add your own script on top:

```
FROM abacosamples/py3_base_v3:py3.12
ADD myactor.py /myactor.py
CMD ["python", "/myactor.py"]
```

### Tags ###

| Tag | Python | tapipy | cloudpickle |
|---|---|---|---|
| `py3.12`, `26Q4.0-py3.12` | 3.12 | 26.4.0 | 3.1.3 |
| `latest` (2021, not rebuilt) | 3.7 | 0.3.2, copied in from `tapipy/` | 2.0.0 |

Dependencies are pinned in `requirements.txt`, generated from `requirements.in` with
`uv pip compile requirements.in --python-version 3.12 -o requirements.txt`. Build with
`docker build -t abacosamples/py3_base_v3:py3.12 .`

The `tapipy/` directory is the copy the `latest` image was built with; the Dockerfile no longer
uses it.
