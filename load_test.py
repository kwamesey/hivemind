import time, requests, pymysql

# Script written by Claude Code AI to test the throughput of the HiveMind system.
# Sends N jobs to the API, waits for them to complete, and then reports the total time, throughput, average queue wait time, 
# and average processing time.

N = 2  # number of jobs to send (was 100 for the recorded test)

db = pymysql.connect(host="localhost", user="root", password="hivemind",
                     database="hivemind", autocommit=True)

# 1. Send N jobs to the API and keep their IDs
ids = []
start = time.time()
for i in range(N):
    resp = requests.post("http://127.0.0.1:8000/jobs",
                         json={"type": "question", "input": f"job {i}"})
    ids.append(resp.json()["job_id"])
print(f"Submitted {N} jobs in {time.time() - start:.2f}s")

# 2. Wait until MariaDB says all of them are completed
blanks = ",".join(["%s"] * N)   # builds "%s,%s,%s,..." one blank per ID
while True:
    with db.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM jobs WHERE status = 'completed' AND id IN ({blanks})", ids)
        done = cur.fetchone()[0]
    print(f"{done}/{N} done", end="\r")
    if done == N:
        break
    time.sleep(1)

# 3. Ask MariaDB for the numbers
with db.cursor() as cur:
    cur.execute(f"""
        SELECT
          TIMESTAMPDIFF(MICROSECOND, MIN(created_at), MAX(completed_at)) / 1000000,
          AVG(TIMESTAMPDIFF(MICROSECOND, created_at, started_at)) / 1000,
          AVG(TIMESTAMPDIFF(MICROSECOND, started_at, completed_at)) / 1000
        FROM jobs WHERE id IN ({blanks})""", ids)
    total_s, wait_ms, proc_ms = cur.fetchone()

print(f"\nTotal time:    {total_s:.2f} s")
print(f"Throughput:      {N / float(total_s):.2f} jobs/sec")
print(f"Avg queue wait:  {wait_ms:.0f} ms")
print(f"Avg processing:  {proc_ms:.0f} ms")