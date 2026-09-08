FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt /tmp/req.txt
RUN pip install --no-cache-dir fastapi uvicorn httpx pydantic redis
COPY services/investigation-agent /app
COPY libs /libs
ENV PYTHONPATH=/:/libs
CMD ["uvicorn","main:app","--host","0.0.0.0","--port","8085"]
