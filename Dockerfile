# The Sentence checker / Impact checker, as a Docker image for Cloudflare Containers.
# Settings come from environment variables (see README), never from this file.
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install the libraries first (this step is cached when only the code changes).
COPY requirements.txt .
RUN pip install -r requirements.txt

# The app itself.
COPY main.py sentence_check.py wk_data.py word_log.py content_checker.py mnemonic_rules.py style_rules.py context_rules.py sound_keywords.py guidelines.py ai_check.py notion_plan.py notion_ticket.py ./
COPY templates ./templates

# Run as a normal user, not root.
RUN useradd --create-home app && mkdir data && chown app data
USER app

EXPOSE 8080
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8080"]
