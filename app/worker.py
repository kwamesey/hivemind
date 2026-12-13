import redis,uuid,time,pymysql,anthropic
from dotenv import load_dotenv
load_dotenv()  # Load environment variables from .env file

# creates Redis connection and MariaDB connection. Redis is used for job queueing 
# and MariaDB is used for job tracking and results storage.
r = redis.Redis(host='localhost', port=6379, decode_responses=True)
db = pymysql.connect(host='localhost', user='root', password='hivemind', database='hivemind', autocommit=True)

# AI client for processing jobs. Reads API key from .env
client = anthropic.Anthropic()  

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

def call_llm(prompt):
    response = client.messages.create(
        model="claude-haiku-5-5",
        max_tokens = 300,
        messages=[{"role": "user", "content": prompt}]
    )
    for reply in response.content:
            if reply.type == "text":
                return reply.text

PROMPTS = {"question": "Answer this question clearly in 2-3 sentences:\n\n", 
           "summarize": "Summarize this text in 3 bullet points:\n\n", 
           "rewrite": "Rewrite this to be clearer and more professional:\n\n",
           }


# Processes one job: builds the prompt from its type and calls Claude,
# with up to 3 attempts (exponential backoff between them).
# On success: saves the result to Redis and MariaDB, marks it completed, and XACKs it.
# If every attempt fails: marks it failed, adds it to the dead_letter stream, and XACKs it.
def process_job(job_data, redis_id):
    job_id, job_input, job_type =job_data["id"], job_data["input"], job_data["type"]
    db.ping(reconnect=True)
    with db.cursor() as cur:
        cur.execute("UPDATE jobs SET started_at = NOW(3) WHERE id = %s", (job_id,))

    prompt = PROMPTS.get(job_type, "") + job_input

    for attempt in range(3):  # Retry up to 3 times
        try :
            result = call_llm(prompt)  #call to the LLM to process the job input and get the result
            break
        except Exception as e:
            print(f"Error processing job {job_id} on attempt {attempt + 1}: {e}")
            if attempt == 2:  # If it's the last attempt, mark it failed
                r.hset(name = f"job:{job_id}", mapping = {"result" : str(e), "status": "failed"})
                db.ping(reconnect=True)
                with db.cursor() as cur:
                    cur.execute("UPDATE jobs SET result = %s, status = %s, completed_at = NOW(3) WHERE id = %s ", (str(e),"failed",job_id))

                r.xadd("dead_letter", {"id" : job_id, "error": str(e)}) # creates Redis stream for failed jobs and stores job inside
                r.xack("job_queue","workers",redis_id) # acknowledged the failed job in our normal stream, so that we never try to do it again
                return

            time.sleep(2 ** attempt)  # Wait before retrying

    #update the job in Redis with the result and status
    r.hset(name = f"job:{job_id}", mapping={"result": result, "status": "completed"})

    #update the job in the database with the result and status
    db.ping(reconnect=True)
    with db.cursor() as cur:
        cur.execute("UPDATE jobs SET result = %s, status = %s, completed_at = NOW(3) WHERE id = %s", (result, "completed", job_id))

    #printing and acknowledging the job in the stream. 
    print(f"Processed job {job_id} of type {job_type} with input {job_input}. Result: {result}")
    acked = r.xack("job_queue", "workers", redis_id)

    #if the job wasn't acknowledged, print an error message to the console
    if acked == 0:
        print(f"Failed to acknowledge message {redis_id} for job {job_id}")


while True:
    #grabs a pending job from the stream that has been idle for at least 30 seconds (crashed worker scenario).
    # If there are no pending jobs, it will return an empty list.
    claim_pending_job = r.xautoclaim("job_queue", "workers", f"worker-{work_id}", min_idle_time=30000, count=1)

    # if there is a pending job we process it and acknowledge it, 
    # otherwise we read a new job from the stream
    if claim_pending_job[1] != []:
        redis_id, job_data = claim_pending_job[1][0]
        print(f"Claimed & Processing Pending Job {job_data['id']}")
        process_job(job_data, redis_id)

    
    messages = r.xreadgroup("workers",f"worker-{work_id}", {"job_queue":">"}, count=1, block=5000)
    #print(messages) check to see how messages are printed in the console, for debugging purposes
    if messages == []:
        continue
    stream_name,entries = messages[0]
    redis_id, job_data = entries[0]
    print(f"Processing Job {job_data['id']}")
    process_job(job_data, redis_id)
