from fastapi import FastAPI,HTTPException
from pydantic import BaseModel
import redis,uuid,pymysql

#creats API instance and Redis connection
app = FastAPI()
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

db = pymysql.connect(host='localhost', user='root', password='hivemind', database='hivemind')
#dictionary to hold jobs in memory, keyed by job ID (temporary solution, will be replaced by mySQL(mariadb) database)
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
    #store the job in Redis as a dictionary and add it to the job_queue stream
    r.hset(name = f"job:{job.id}", mapping={"type": job.type, "status": job.status, "input": job.input})
    #inserting job into database(MySQL, (mariaDB)) for permanent history
    with db.cursor() as cur:
        cur.execute(
            "INSERT INTO jobs (id, type, input, status) VALUES (%s, %s, %s, %s)",
            (job.id, job.type, job.input, job.status),
        )
    db.commit()

    r.xadd("job_queue", {"id": job.id, "input": job.input, "type": job.type})
    return {"job_id": job.id, "status": job.status}

@app.get("/jobs/{job_id}")
# Endpoint to retrieve a specific job by its ID
def get_job(job_id: str):
    #gets the job from the Redis dictionary by its ID, 
    # if it doesn't exist, raises a 404 error
    job = r.hgetall(f"job:{job_id}")
    if job == {}:
        raise HTTPException(status_code=404, detail="Job not found")
    return job