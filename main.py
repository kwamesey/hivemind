from fastapi import FastAPI,HTTPException
from pydantic import BaseModel
import redis
import uuid

#creats API instance and Redis connection
app = FastAPI()
r = redis.Redis(host='localhost', port=6379, decode_responses=True)
#dictionary to hold jobs in memory, keyed by job ID (temporary solution, will be replaced by SQLite database)
jobs = {}
#a job request: client sends type and input, server fills in ID and status
class Job(BaseModel):
    id: str | None = None
    status: str | None  = None
    type: str
    input: str


@app.get("/")
# Get the root endpoint
def root():
    return {"status": "ok"}

@app.post("/jobs")
# Endpoint to create a new job. Create a job, queue in Redis and return ID right away 
# so client doesn't have to wait for processing to finish
def create_job(job: Job):
    job.id = str(uuid.uuid4())
    job.status = "queued"
    jobs[job.id] = job
    r.xadd("jobs", {"id": job.id, "input": job.input, "type": job.type})
    return {"job_id": job.id, "status": job.status}

@app.get("/jobs/{job_id}")
# Endpoint to retrieve a specific job by its ID
def get_job(job_id: str):
    job = jobs.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job