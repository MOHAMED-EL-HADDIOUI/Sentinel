FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt /tmp/req.txt
RUN pip install --no-cache-dir fastapi uvicorn numpy scikit-learn scipy kafka-python-ng redis pydantic
COPY services/anomaly-engine /app
COPY libs /libs
ENV PYTHONPATH=/:/libs
CMD ["uvicorn","main:app","--host","0.0.0.0","--port","8081"]
