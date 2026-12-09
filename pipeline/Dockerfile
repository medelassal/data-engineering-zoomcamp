FROM python:3.13.11-slim
COPY --from=ghcr.io/astral-sh/uv:latest /uv /bin/

WORKDIR /code

COPY pyproject.toml .python-version uv.lock ./

RUN uv sync --locked --no-dev --no-install-project

# RUN pip install pandas pyarrow


ENV PATH="/code/.venv/bin:$PATH"

COPY pipeline.py . 

ENTRYPOINT ["python", "pipeline.py"]
