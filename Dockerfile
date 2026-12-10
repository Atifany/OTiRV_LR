FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src ./src

# По умолчанию запускаем продюсер; консьюмер переопределяет команду.
CMD ["python", "-u", "src/producer.py"]
