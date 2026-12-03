# Bước 1: build giao diện React (Vite)
FROM node:22-bookworm-slim AS web
WORKDIR /web
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

# Bước 2: backend FastAPI phục vụ API + giao diện đã build
FROM python:3.11-slim-bookworm
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY backend/ ./
COPY --from=web /web/dist ./static
ENV PYTHONUNBUFFERED=1 DATA_DIR=/data GENERATOR_DIR=/opt/generator DASHBOARD_DIR=/opt/dashboard
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
