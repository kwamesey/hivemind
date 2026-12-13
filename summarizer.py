import redis,anthropic
from dotenv import load_dotenv
load_dotenv()

# creates Redis connection  
r = redis.Redis(host='localhost', port=6379, decode_responses=True)
#Grabs every job that has been sent to the dead letter queue (failed jobs) 
# and stores them in a list called dead_jobs
dead_jobs = r.xrange("dead_letter")

#Makes a call to the LLM to summarize the errors and suggest fixes. 
# The prompt is constructed by grouping the failed jobs by root cause and asking for a fix.
client = anthropic.Anthropic()  # AI client for processing jobs. Reads API key from .env
def call_llm(prompt):
    response = client.messages.create(
        model="claude-haiku-5-5",
        max_tokens = 500,
        messages=[{"role": "user", "content": prompt}]
    )
    
    for reply in response.content:
        if reply.type == "text":
            return reply.text

error_log = []

#Iterate through the dead jobs and log their errors
for job in dead_jobs:
    redis_id,job_info = job
    error = job_info["error"]
    job_id = job_info["id"]

    error_info = f"Job: {job_id} ran into error: {error}"
    error_log.append(error_info)

if not error_log:
    print("No failed jobs found in the dead letter queue.")
    exit()

#All errors are joined into a single string to be sent to the LLM for summarization and suggested fixes.
error_summary = "\n".join(error_log)

#prompt is constructed to ask the LLM to group the failed jobs by root cause and suggest a fix.
prompt = f"Group these failed jobs by root cause and suggest a fix:\n {error_summary}" 

#repsonse from the LLM with a summary of the errors and suggested fixes
llm_response = call_llm(prompt)

print("Summary of failed jobs and suggested fixes:\n")
print(llm_response)



