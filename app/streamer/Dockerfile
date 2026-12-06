FROM python:3.11-slim
WORKDIR /app
COPY app/streamer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt
COPY app/streamer/streamer.py /app/streamer.py
CMD ["python", "-u", "/app/streamer.py"]
