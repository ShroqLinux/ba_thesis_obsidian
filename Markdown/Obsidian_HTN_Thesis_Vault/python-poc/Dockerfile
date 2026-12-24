FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY GTPyhop/gtpyhop.py GTPyhop/
COPY sead_htn.py params.py sensors.py protocol.py planner.py rules.py test_cases.py worker.py monitor.py dispatcher.py voter.py ./
COPY web/ web/

CMD ["python", "worker.py"]
