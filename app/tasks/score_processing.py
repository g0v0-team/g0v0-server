from app.dependencies.scheduler import get_scheduler
from app.service.score_processing import process_pending_scores

get_scheduler().add_job(process_pending_scores, "interval", id="process_pending_scores", seconds=5)
