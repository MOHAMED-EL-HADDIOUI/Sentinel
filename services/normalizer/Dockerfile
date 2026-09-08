FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt /tmp/req.txt
RUN pip install --no-cache-dir kafka-python-ng pydantic
COPY services/normalizer /app
COPY libs /libs
ENV PYTHONPATH=/:/libs
CMD ["python","worker.py"]
