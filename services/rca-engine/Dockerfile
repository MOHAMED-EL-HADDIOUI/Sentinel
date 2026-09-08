FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt /tmp/req.txt
RUN pip install --no-cache-dir fastapi uvicorn networkx numpy pydantic httpx
COPY services/rca-engine /app
COPY libs /libs
ENV PYTHONPATH=/:/libs
CMD ["uvicorn","main:app","--host","0.0.0.0","--port","8084"]
