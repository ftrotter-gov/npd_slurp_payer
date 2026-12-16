# npd_slurp_payer harvest container (AWS Batch on Fargate).
# Python pinned to 3.12: Great Expectations 0.18 / inlaw do not support 3.14,
# and numpy<2 (GX 0.18) has no 3.13 wheels for the pinned version.
# Pulled from AWS's public ECR mirror of the Docker Hub official image
# (byte-identical) so in-VPC CodeBuild is not subject to Docker Hub's
# anonymous pull rate limit (429) over the shared NAT egress IP.
FROM public.ecr.aws/docker/library/python:3.12-slim

# Non-interactive, no .pyc, unbuffered logs (so CloudWatch sees output live).
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Dependencies first for layer caching.
COPY requirements.txt .
RUN pip install --upgrade pip && pip install -r requirements.txt

# Application code. Data caches, tests scratch, and local seeds are excluded via
# .dockerignore so no harvested payer data is ever baked into the image.
COPY . .

# go.py dispatches the numbered steps (10 download / 20 classify / 30 split /
# 40 validate). Batch overrides `command` per run (e.g. a single shard CSV).
ENTRYPOINT ["python", "go.py"]
CMD ["--help"]
