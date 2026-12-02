# Backend image: THis launch the full API 
FROM python:3.12-slim

#Env. variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

#Change the work-directory
WORKDIR /app

# Install the locked Compose runtime before copying application source.
COPY pyproject.toml requirements-compose.txt ./
RUN python -m pip install pip==26.3 setuptools==84.2.1 wheel==0.48.0 \
 && python - <<'PY' > /tmp/requirements.txt 
import tomllib 
#install dependencies 
with open("pyproject.toml", "rb") as fh:
    print("\n".join(tomllib.load(fh)["project"]["dependencies"]))
PY
RUN pip install -r /tmp/requirements.txt -c requirements-compose.txt

# Copy the src files.
COPY src ./src
RUN pip install --no-deps --no-build-isolation .

# RAW API Snapshots
RUN useradd --create-home --uid 1000 app \
 && mkdir -p /data/snapshots \
 && chown -R app:app /data
USER app

EXPOSE 8000
CMD ["uvicorn", "space_app.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
