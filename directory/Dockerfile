FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi==0.115.12 "uvicorn[standard]==0.34.0" httpx
COPY directory/directory.py .
EXPOSE 8200
CMD ["uvicorn", "directory:app", "--host", "0.0.0.0", "--port", "8200"]
