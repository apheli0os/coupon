import re
import subprocess
import sys
import time

CENTRAL_THROTTLE = re.compile(
    r"^\[ERROR\].*Could not transfer artifact .+ from/to central "
    r"\(https://repo\.maven\.apache\.org/maven2/?\): status code: 429\b"
)
TEST_EVIDENCE = re.compile(
    r"^\[INFO\]\s+(?:Running \S|Tests run:)|^\[ERROR\]\s+(?:Tests run:|Failures:|Errors:|COMPILATION ERROR)"
)


def run(arguments, spawn=subprocess.Popen, pause=time.sleep):
    for attempt in range(2):
        throttled = False
        tested = False
        with spawn(["mvn", *arguments], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                   text=True, errors="replace") as process:
            for line in process.stdout:
                print(line, end="", flush=True)
                throttled = throttled or bool(CENTRAL_THROTTLE.search(line))
                tested = tested or bool(TEST_EVIDENCE.search(line))
            code = process.wait()
        if attempt or not code or tested or not throttled:
            return code
        print("Maven Central throttled artifact resolution before any tests. Retrying once after 45 seconds.", flush=True)
        pause(45)


if __name__ == "__main__":
    sys.exit(run(sys.argv[1:]))
