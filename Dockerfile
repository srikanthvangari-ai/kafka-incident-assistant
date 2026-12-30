FROM python:3.12-slim
WORKDIR /srv
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app app
COPY knowledge knowledge
RUN useradd --create-home assistant && mkdir var && chown assistant var
USER assistant
ENV WEB_HOST=0.0.0.0
CMD ["python", "-m", "app.main", "serve"]
