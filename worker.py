import redis,uuid,time
# creates Redis connection
r = redis.Redis(host='localhost', port=6379, decode_responses=True)

#creates group for the workers to read from the job_queue stream.
#If a group exists already, it will raise a BUSYGROUP error, which we catch and ignore
try:
    r.xgroup_create("job_queue", "workers", id = "0", mkstream=True)
except redis.exceptions.ResponseError as e:
    if "BUSYGROUP" in str(e):
        pass
    else:
        raise e

#Create a unique worker ID for this instance of the worker
work_id = (uuid.uuid4().hex[:4])

#Once we get a job, we simulate processing it by sleeping for 2 seconds, 
# then we uppercase the input and store it in Redis as the result. 
# We also update the job status to "completed" and acknowledge the message in the stream.
while True:
    messages = r.xreadgroup("workers",f"worker-{work_id}", {"job_queue":">"}, count=1, block=5000)
    print(messages)
    if messages == []:
        continue
    stream_name,entries = messages[0]
    redis_id, job_data = entries[0]
    job_id = job_data["id"]
    job_input = job_data["input"]
    job_type = job_data["type"]

    time.sleep(2) #simulate processing time

    result = job_input.upper() #simulate processing result

    #creating a dictionary to hold the result and status, then storing it in Redis
    r.hset(name = f"job:{job_id}", mapping={"result": result, "status": "completed"})
    #acknowledge the message in the stream so it won't be processed again
    acked = r.xack(stream_name, "workers", redis_id)
    #if the message was not acknowledged, print a warning
    if acked == 0:
        print(f"Failed to acknowledge message {redis_id} for job {job_id}")





    

