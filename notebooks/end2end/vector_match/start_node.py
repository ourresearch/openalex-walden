"""oxjob #2198: runs on a job cluster at the start of Vector Matcher Nightly so the machine (GPU 4-17 min to start, CPU ~3.5) is up when
Vector_Embed or Vector_Decide reaches it. A shared job cluster stays up until the last task that uses it finishes. Does nothing else."""
import os

print(f"node up: {os.cpu_count()} cores")
