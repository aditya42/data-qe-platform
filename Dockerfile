FROM python:3.12-slim
WORKDIR /app
COPY requirements*.txt ./
RUN pip install --no-cache-dir -r requirements-sources.txt && useradd -m runner && chown runner /app
COPY qe ./qe
COPY examples ./examples
COPY dashboard.html .
USER runner
EXPOSE 8000
CMD ["uvicorn","qe.api:app","--host","0.0.0.0"]
