import subprocess, sys, time, shlex

# Convenience launcher: starts 5 nodes on localhost ports 5001..5005

def main():
    procs = []
    peers = [f"127.0.0.1:{p}" for p in range(5001, 5006)]
    for i,p in enumerate(range(5001, 5006), start=1):
        other = [x for x in peers if not x.endswith(str(p))]
        cmd = f"{sys.executable} -m paxos.node --port {p} --peers {','.join(other)}"
        print("START:", cmd)
        procs.append(subprocess.Popen(shlex.split(cmd)))
        time.sleep(0.2)
    print("All nodes started. Ctrl+C here to stop them (best-effort).")
    try:
        for p in procs:
            p.wait()
    except KeyboardInterrupt:
        for p in procs:
            p.terminate()

if __name__ == "__main__":
    main()
