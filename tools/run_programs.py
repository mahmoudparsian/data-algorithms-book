#!/usr/bin/env python3
"""
run_programs.py: run every program of the book (every class with a main method)
on Spark 4.3.0, the way a reader runs it:

    Spark programs (Java and Scala):  scripts/run_spark.sh <class> <args...>
    MapReduce and plain Java:         scripts/run_mapreduce.sh <class> <args...>
    PySpark programs (src/python):    $SPARK_HOME/bin/spark-submit <file.py> <args...>

The arguments come from tools/programs.json ("programs": one entry per class):

    "org.dataalgorithms.chap03.spark.Top10": {
        "args": ["data/chap03/cats.txt"],   # {out} = a fresh output folder for this program
        "launcher": "spark",                # optional: "spark" or "mapreduce" (default: by imports)
        "workdir": true,                    # optional: run inside {out} ({root} = the repo),
                                            #   or inside the {out} of the class named here
        "files": {"a/b.json": "data/x.json"},  # optional: copy into the work folder first
        "requires": "a YARN cluster",       # optional: skipped (not run) unless --all
        "needs": ["org...BuildModel"],      # optional: run these first; {out:<class>} = their output
        "env": {"SPARK_SUBMIT_OPTIONS": "--conf ..."}  # optional: environment variables
    }

A run passes when the program exits with 0, prints no usage message, and
throws no exception. Its stdout is kept in build/run_out/<class>.stdout;
logs of failed runs go to build/run_logs/.

usage:
    python tools/run_programs.py                  # all programs (build the jar first)
    python tools/run_programs.py chap03 chapB05   # classes whose name contains a word
    python tools/run_programs.py --all            # include programs that need a cluster
    python tools/run_programs.py --list           # list programs and launchers
"""
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads((ROOT / "tools" / "programs.json").read_text())["programs"]
OUT = ROOT / "build" / "run_out"
LOGS = ROOT / "build" / "run_logs"
FAILURE = re.compile(r'^\s*usage\b|Exception in thread "main"|^\S*Exception: |^\s*at org\.dataalgorithms\.',
                     re.M | re.I)


def find_programs():
    """{class name: source path} for every Java/Scala source with a main method,
    {path: path} for every PySpark program"""
    out = subprocess.run(["git", "ls-files", "src/main/java/*.java", "src/main/scala/*.scala", "src/python/*.py"],
                         cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
    programs = {}
    for path in out:
        if path.endswith(".py"):
            programs[path] = path
            continue
        text = (ROOT / path).read_text(encoding="utf-8")
        name = re.sub(r"^src/main/(java|scala)/", "", path).rsplit(".", 1)[0].replace("/", ".")
        if path.endswith(".java"):
            if re.search(r"public\s+static\s+void\s+main\s*\(", text):
                programs[name] = path
        else:
            for obj in re.findall(r"^object\s+(\w+)[^{]*\{(?:(?!^object\s).)*?def main\(", text, re.M | re.S):
                programs[name.rsplit(".", 1)[0] + "." + obj] = path
    return programs


def order_with_needs(chosen):
    """the chosen classes plus the classes they need, each after the ones it needs"""
    ordered = []

    def visit(c):
        if c in ordered:
            return
        for n in CONFIG[c].get("needs", []):
            if n not in CONFIG:
                sys.exit(f"tools/programs.json: {c} needs an unknown class {n}")
            visit(n)
        ordered.append(c)

    for c in chosen:
        visit(c)
    return ordered


def substitute(arg, out):
    arg = re.sub(r"\{out:([\w.$]+)\}", lambda m: str(OUT / m.group(1)), arg)
    return arg.replace("{out}", str(out)).replace("{root}", str(ROOT))


def run(cmd, cwd, env, timeout):
    """run cmd (stdin: /dev/null); on timeout kill its whole process group (the launcher
    script and the JVM it started), so a hanging program cannot slow down the next ones"""
    proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, start_new_session=True)
    try:
        out, err = proc.communicate(timeout=timeout)
        return subprocess.CompletedProcess(cmd, proc.returncode, out, err)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        out, err = proc.communicate()
        return subprocess.CompletedProcess(cmd, 1, out, f"{err}\nTIMEOUT after {timeout}s (killed)")


def launcher(path, cfg):
    if "launcher" in cfg:
        return cfg["launcher"]
    if path.endswith(".py"):
        return "python"
    if path.endswith(".scala"):
        return "spark"
    return "spark" if "import org.apache.spark" in (ROOT / path).read_text(encoding="utf-8") else "mapreduce"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("words", nargs="*", help="only programs whose name contains one of these words")
    ap.add_argument("--all", action="store_true", help="also run programs that need a cluster")
    ap.add_argument("--list", action="store_true", help="list the programs, do not run them")
    ap.add_argument("--timeout", type=int, default=300, help="seconds per program (default 300)")
    opts = ap.parse_args()

    programs = find_programs()
    problems = sorted(set(programs) - set(CONFIG)), sorted(set(CONFIG) - set(programs))
    if problems[0]:
        sys.exit(f"programs missing from tools/programs.json: {problems[0]}")
    if problems[1]:
        sys.exit(f"tools/programs.json lists classes that do not exist: {problems[1]}")

    chosen = [c for c in sorted(programs) if not opts.words or any(w in c for w in opts.words)]
    chosen = order_with_needs(chosen)
    if opts.list:
        for c in chosen:
            cfg = CONFIG[c]
            print(f"{launcher(programs[c], cfg):9} {c}" + (f"  (requires {cfg['requires']})" if "requires" in cfg else ""))
        return

    if not opts.words:
        shutil.rmtree(OUT, ignore_errors=True)
    shutil.rmtree(LOGS, ignore_errors=True)
    OUT.mkdir(parents=True, exist_ok=True)
    passed, failed, skipped = 0, [], []
    for c in chosen:
        cfg = CONFIG[c]
        if cfg.get("requires") and not opts.all:
            skipped.append((c, cfg["requires"]))
            continue
        out = OUT / c
        shutil.rmtree(out, ignore_errors=True)
        out.mkdir(parents=True)
        workdir = cfg.get("workdir")
        cwd = OUT / workdir if isinstance(workdir, str) else (out if workdir else ROOT)
        for dest, src in cfg.get("files", {}).items():
            (cwd / dest).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(ROOT / src, cwd / dest)
        args = [substitute(a, out) for a in cfg.get("args", [])]
        kind = launcher(programs[c], cfg)
        if kind == "python":
            spark_home = Path(os.environ.get("SPARK_HOME", Path.home() / "spark-4.3.0"))
            cmd = [str(spark_home / "bin" / "spark-submit"), "--driver-java-options",
                   f"-Dlog4j2.configurationFile={ROOT / 'scripts' / 'log4j2.properties'}", str(ROOT / c), *args]
        else:
            cmd = [str(ROOT / "scripts" / f"run_{kind}.sh"), c, *args]
        start = time.time()
        p = run(cmd, cwd, {**os.environ, **cfg.get("env", {})}, opts.timeout)
        ok = p.returncode == 0 and not FAILURE.search(p.stdout + "\n" + p.stderr)
        print(f"{'ok  ' if ok else 'FAIL'} {time.time() - start:5.0f}s  {c}", flush=True)
        (OUT / f"{c}.stdout").write_text(p.stdout)
        if ok:
            passed += 1
        else:
            failed.append(c)
            LOGS.mkdir(parents=True, exist_ok=True)
            (LOGS / f"{c}.log").write_text(f"$ {' '.join(cmd)}\n(cwd {cwd})\nexit={p.returncode}\n"
                                           f"--- stdout\n{p.stdout}\n--- stderr\n{p.stderr}")
    for c, why in skipped:
        print(f"skip         {c}  (requires {why})")
    print(f"\n{passed} passed, {len(failed)} failed, {len(skipped)} skipped")
    if failed:
        print(f"logs of failed programs: {LOGS.relative_to(ROOT)}/")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
