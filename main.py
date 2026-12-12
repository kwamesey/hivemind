from fastapi import FastAPI,HTTPException
from pydantic import BaseModel
import redis
import uuid

app = FastAPI()
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

jobs = {}
class Job(BaseModel):
    id: str | None = None
    status: str | None  = None
    type: str
    input: str


@app.get("/")
def root():
    return {"status": "ok"}

@app.post("/jobs")
def create_job(job: Job):
    job.id = str(uuid.uuid4())
    job.status = "queued"
    jobs[job.id] = job
    r.xadd("jobs", {"id": job.id, "input": job.input, "type": job.type})
    return {"job_id": job.id, "status": job.status}

@app.get("/jobs/{job_id}")
def get_job(job_id: str):
    job = jobs.get(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return job