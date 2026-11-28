FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi==0.115.12 "uvicorn[standard]==0.34.0" redis==5.2.1 httpx
COPY cache/cache.py .
EXPOSE 8300
CMD ["uvicorn", "cache:app", "--host", "0.0.0.0", "--port", "8300"]
