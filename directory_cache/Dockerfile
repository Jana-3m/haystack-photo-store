FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi==0.115.12 "uvicorn[standard]==0.34.0" httpx
COPY directory_cache/directory_cache.py .
EXPOSE 8201
CMD ["uvicorn", "directory_cache:app", "--host", "0.0.0.0", "--port", "8201"]
