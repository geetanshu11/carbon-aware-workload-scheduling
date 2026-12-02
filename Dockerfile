FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY carbon_*.py run_pipeline.py verify_rebuild.py pytest.ini ./
COPY sql ./sql
COPY tests ./tests
COPY notebooks/legacy/Carbon_Aware_Compute_Data_Platform.ipynb ./notebooks/legacy/
CMD ["python", "run_pipeline.py", "demo"]
