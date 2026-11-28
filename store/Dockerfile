
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY store/store.py .

EXPOSE 8101

CMD ["uvicorn", "store:app", "--host", "0.0.0.0", "--port", "8101"]
