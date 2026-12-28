FROM python:3.12-slim
WORKDIR /app
COPY pipeline.py test_pipeline.py ./
COPY data/ data/
RUN python -m unittest -v
CMD ["python", "pipeline.py"]
