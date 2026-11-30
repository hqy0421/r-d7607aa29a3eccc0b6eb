FROM python:3.12-slim
WORKDIR /workspace/typebridge
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1
COPY . .
EXPOSE 8080
ENTRYPOINT ["python", "-m", "typebridge"]
CMD ["serve", "--host", "0.0.0.0", "--port", "8080", "--database", "/data/typebridge.db"]
