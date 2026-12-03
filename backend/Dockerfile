# Backend image: THis launch the full API 
FROM python:3.12-slim

#Env. variables
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HF_HOME=/models/hf

#Change the work-directory
WORKDIR /app

# Install the locked Compose runtime before copying application source.
# The chroma extra powers seed step 5 and the Ask assistant; the PyTorch CPU
# index keeps torch to the CPU wheel instead of the multi-GB CUDA build.
COPY pyproject.toml requirements-compose.txt ./
RUN python -m pip install pip==26.3 setuptools==84.2.1 wheel==0.48.0 \
 && python - <<'PY' > /tmp/requirements.txt
import tomllib
#install dependencies
with open("pyproject.toml", "rb") as fh:
    project = tomllib.load(fh)["project"]
print("\n".join(project["dependencies"] + project["optional-dependencies"]["chroma"]))
PY
RUN pip install -r /tmp/requirements.txt -c requirements-compose.txt \
      --extra-index-url https://download.pytorch.org/whl/cpu

# Copy the src files.
COPY src ./src
RUN pip install --no-deps --no-build-isolation .

# RAW API Snapshots and the Hugging Face model cache (a Compose volume)
RUN useradd --create-home --uid 1000 app \
 && mkdir -p /data/snapshots /models/hf \
 && chown -R app:app /data /models
USER app

EXPOSE 8000
CMD ["uvicorn", "space_app.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
