FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY leboncoin_scraper.py .

CMD ["python", "-u", "leboncoin_scraper.py"]