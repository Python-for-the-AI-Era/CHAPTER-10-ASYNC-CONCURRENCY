from celery import Celery, group, chain, chord, signature
from celery.utils.log import get_task_logger
from celery.exceptions import SoftTimeLimitExceeded
from datetime import timedelta

# ── App creation and configuration ────────────────────────
app = Celery("myapp",
             broker="redis://localhost:6379/0",
             backend="redis://localhost:6379/1")

app.conf.update(
    task_serializer         = "json",
    result_serializer       = "json",
    accept_content          = ["json"],
    task_acks_late          = True,    # ack AFTER task finishes -- safe for restarts
    task_reject_on_worker_lost = True, # requeue if worker crashes mid-task
    worker_prefetch_multiplier = 1,    # don't reserve more than 1 task per worker
    task_soft_time_limit    = 300,     # raise SoftTimeLimitExceeded after 5 min
    task_time_limit         = 360,     # hard kill after 6 min
    task_track_started      = True,    # STARTED state visible in result backend
    result_expires          = 3600,    # results deleted after 1 hour
    task_routes = {
        "myapp.tasks.send_email":      {"queue": "email"},
        "myapp.tasks.process_upload":  {"queue": "heavy"},
        "myapp.tasks.send_push":       {"queue": "default"},
    },
)

logger = get_task_logger(__name__)

# ── Task definitions ──────────────────────────────────────
@app.task(
    bind=True,
    name="myapp.tasks.send_email",
    max_retries=5,
    default_retry_delay=60,
    autoretry_for=(EmailServiceError, ConnectionError),
    retry_backoff=True,           # exponential backoff on retry
    retry_backoff_max=600,        # max 10 min between retries
    retry_jitter=True,            # randomize backoff to avoid thundering herd
)
def send_email(self, user_id: int, template: str, context: dict):
    try:
        user = User.objects.get(id=user_id)
        email_service.send(
            to=user.email,
            template=template,
            context=context,
        )
        logger.info(f"Email sent to {user.email}")
    except SoftTimeLimitExceeded:
        logger.warning(f"Email task {self.request.id} timed out")
        raise
    except Exception as exc:
        logger.error(f"Email failed: {exc}")
        raise self.retry(exc=exc, countdown=2 ** self.request.retries * 30)

@app.task(bind=True, soft_time_limit=120)
def process_upload(self, file_path: str, user_id: int):
    # Update task progress (visible via result.info)
    self.update_state(state="PROGRESS", meta={"current": 0, "total": 100})
    for i, chunk in enumerate(read_chunks(file_path)):
        process_chunk(chunk)
        self.update_state(state="PROGRESS", meta={"current": i, "total": 100})
    return {"processed": True, "file": file_path}

# ── Calling tasks ─────────────────────────────────────────
# Fire and forget (most common)
send_email.delay(user_id=42, template="welcome", context={})

# Full apply_async control
result = send_email.apply_async(
    args=[42],
    kwargs={"template": "welcome", "context": {}},
    countdown=30,          # delay 30 seconds before running
    eta=datetime(2025, 1, 1, 9, 0),  # run at specific time
    expires=3600,          # discard if not picked up within 1h
    priority=9,            # 0=low, 9=high (RabbitMQ)
    queue="email",         # route to specific queue
    retry=True,
)
result.id                  # task UUID
result.status              # PENDING | STARTED | SUCCESS | FAILURE | RETRY
result.ready()             # True when done
result.successful()        # True if SUCCESS
result.get(timeout=10)     # block and return result (or raise exception)

# ── Canvas: composing workflows ───────────────────────────
# chain -- sequential pipeline (output of one goes to next)
workflow = chain(
    fetch_data.s(user_id=42),
    process_data.s(),
    send_report.s(email="hila@example.com"),
)
workflow.delay()

# group -- parallel fan-out
parallel_work = group(
    process_upload.s(f) for f in file_list
)
result = parallel_work.apply_async()
results = result.get()   # wait for all to complete

# chord -- parallel then callback when all done
job = chord(
    (process_upload.s(f) for f in file_list),
    send_report.s(),         # called with list of all results
)
job.delay()

# ── Beat scheduler -- periodic tasks ─────────────────────
from celery.schedules import crontab
app.conf.beat_schedule = {
    "cleanup-every-midnight": {
        "task": "myapp.tasks.cleanup_expired_sessions",
        "schedule": crontab(hour=0, minute=0),  # midnight
    },
    "hourly-health-check": {
        "task": "myapp.tasks.health_check",
        "schedule": timedelta(hours=1),
    },
    "every-15-min-sync": {
        "task": "myapp.tasks.sync_external_data",
        "schedule": crontab(minute="*/15"),
    },
}
# celery -A myapp worker -l info -Q default,email,heavy
# celery -A myapp beat -l info --scheduler django_celery_beat.schedulers:DatabaseScheduler