FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt /tmp/req.txt
RUN pip install --no-cache-dir fastapi uvicorn networkx pydantic redis
COPY services/topology /app
ENV PYTHONPATH=/
CMD ["uvicorn","main:app","--host","0.0.0.0","--port","8083"]
