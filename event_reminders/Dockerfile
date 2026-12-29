FROM python:3.11-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY .env event_reminders_cron.py ./

# Pass --apply from the cron manager to send reminders every 30 minutes.
CMD ["python", "event_reminders_cron.py"]
