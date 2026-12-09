FROM python:3.13.12-slim-bookworm
RUN pip install --no-cache-dir redis==5.2.1
WORKDIR /app
COPY limit.lua load.py ./
ENTRYPOINT ["python", "-u", "load.py"]
