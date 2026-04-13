"""
server.py — Single FastAPI backend that supports:

1) Manual compile + optional run (like your earlier /compile endpoint)
2) Natural-language → gcc command → execute in Docker (POST /gcc/nl_compile)
3) Download compiled binaries (GET /download/{job_id}/{filename})
4) Serves static frontend from ./static/index.html at GET /

Requirements:
  pip install fastapi uvicorn python-multipart openai

Run:
  uvicorn server:app --host 0.0.0.0 --port 8000

Env :
  OPENAI_API_KEY=...
  CBOX_CONTAINER=cbox-ssh            (optional, default cbox-ssh)
  CBOX_WORKDIR=/work/jobs            (optional, default /work/jobs)
  NL_MODEL=gpt-4.1-mini              (optional)
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import shlex
import subprocess
import uuid
import time
import threading

import httpx
import select
import queue
from pathlib import Path
from typing import Any, Literal, Optional

from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

# OpenAI (Natural language → gcc)
from openai import OpenAI


# -----------------------------
# Config
# -----------------------------
CONTAINER_NAME = os.getenv("CBOX_CONTAINER", "cbox-ssh")
CONTAINER_WORKDIR = os.getenv("CBOX_WORKDIR", "/work/jobs")
NL_MODEL = os.getenv("NL_MODEL", "gpt-4.1-mini")

BASE_DIR = Path(__file__).parent.resolve()
ARTIFACTS_DIR = BASE_DIR / "artifacts"
STATIC_DIR = BASE_DIR / "static"

ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
STATIC_DIR.mkdir(parents=True, exist_ok=True)

# _openai_key = os.getenv("OPENAI_API_KEY")
_openai_key = ""
openai_client = OpenAI(
    api_key=_openai_key,
    timeout=httpx.Timeout(30.0, connect=10.0, read=30.0, write=10.0),
    max_retries=1,
)


app = FastAPI(title="C Compile/Run + NL→GCC", version="1.0.0")
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


# -----------------------------
# Interactive GDB sessions
# -----------------------------
GDB_SESSIONS: dict[str, dict[str, Any]] = {}
GDB_SESSIONS_LOCK = threading.Lock()
GDB_SESSION_TTL_SEC = int(os.getenv("GDB_SESSION_TTL_SEC", "1200"))  # 20 minutes default

def _start_stream_reader(proc: subprocess.Popen) -> "queue.Queue[str]":
    q: "queue.Queue[str]" = queue.Queue()

    def _reader():
        try:
            while True:
                ch = proc.stdout.read(1)  # blocks
                if not ch:
                    break
                q.put(ch)
        except Exception:
            pass

    threading.Thread(target=_reader, daemon=True).start()
    return q


def _read_until_gdb_prompt_queue(q: "queue.Queue[str]", timeout_sec: int = 3) -> str:
    out: list[str] = []
    end = time.time() + max(0.1, float(timeout_sec))

    while time.time() < end:
        remaining = end - time.time()
        try:
            ch = q.get(timeout=min(0.1, max(0.0, remaining)))
        except queue.Empty:
            continue

        out.append(ch)
        if "(gdb)" in "".join(out):
            break

    return "".join(out)


def _read_until_gdb_prompt(proc: subprocess.Popen, timeout_sec: int = 3) -> str:
    """Read from proc.stdout until we see a '(gdb)' prompt (or timeout / process exits)."""
    out: list[str] = []
    end = time.time() + max(0.1, float(timeout_sec))

    # Read in small chunks; docker/gdb output is line-buffer-ish but not guaranteed.
    while time.time() < end:
        if proc.poll() is not None:
            # process exited; drain remaining output
            try:
                rest = proc.stdout.read()
                if rest:
                    out.append(rest)
            except Exception:
                pass
            break

        try:
            r, _, _ = select.select([proc.stdout], [], [], 0.1)
        except Exception:
            break

        if not r:
            continue

        try:
            chunk = proc.stdout.read(1)
        except Exception:
            break

        if not chunk:
            break

        out.append(chunk)
        if "(gdb)" in "".join(out):
            break

    return "".join(out)


def _close_gdb_session(session_id: str) -> None:
    with GDB_SESSIONS_LOCK:
        sess = GDB_SESSIONS.pop(session_id, None)

    if not sess:
        return

    proc = sess.get("proc")
    if not proc:
        return

    try:
        # Try graceful quit first
        if proc.stdin:
            proc.stdin.write("quit\n")
            proc.stdin.flush()
    except Exception:
        pass

    try:
        proc.terminate()
    except Exception:
        pass


def _cleanup_gdb_sessions_forever() -> None:
    while True:
        now = time.time()
        stale: list[str] = []
        with GDB_SESSIONS_LOCK:
            for sid, sess in list(GDB_SESSIONS.items()):
                if now - float(sess.get("last_used", 0)) > GDB_SESSION_TTL_SEC:
                    stale.append(sid)

        for sid in stale:
            try:
                _close_gdb_session(sid)
            except Exception:
                pass

        time.sleep(30)


threading.Thread(target=_cleanup_gdb_sessions_forever, daemon=True).start()


# -----------------------------
# Host/Docker helpers
# -----------------------------
def run_host(cmd: list[str], timeout: int = 30) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
            shell=False,
        )
    except subprocess.TimeoutExpired:
        raise HTTPException(status_code=504, detail=f"Command timed out after {timeout}s: {cmd}")


def is_container_running(name: str) -> bool:
    p = run_host(["docker", "inspect", "-f", "{{.State.Running}}", name], timeout=10)
    return p.returncode == 0 and p.stdout.strip() == "true"


def docker_exec(args: list[str], timeout: int = 30) -> subprocess.CompletedProcess:
    return run_host(["docker", "exec", CONTAINER_NAME, *args], timeout=timeout)


def docker_cp_to_container(src: Path, dst_in_container: str, timeout: int = 15) -> None:
    p = run_host(["docker", "cp", str(src), f"{CONTAINER_NAME}:{dst_in_container}"], timeout=timeout)
    if p.returncode != 0:
        raise HTTPException(status_code=500, detail=f"docker cp failed:\n{p.stderr}")


def docker_cp_from_container(src_in_container: str, dst: Path, timeout: int = 15) -> None:
    p = run_host(["docker", "cp", f"{CONTAINER_NAME}:{src_in_container}", str(dst)], timeout=timeout)
    if p.returncode != 0:
        raise HTTPException(status_code=500, detail=f"docker cp (from container) failed:\n{p.stderr}")


# -----------------------------
# Input sanitization (manual compile/run endpoint)
# -----------------------------
BAD_CHARS = re.compile(r"[;&|`$><]")  # block obvious shell metacharacters
NAME_OK = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


def sanitize_flags(flags: str) -> str:
    flags = (flags or "").strip()
    if not flags:
        return ""
    if BAD_CHARS.search(flags):
        raise HTTPException(status_code=400, detail="Invalid characters in flags.")
    # Prevent user from specifying output; we control -o path
    if re.search(r"(^|\s)-o(\s|$)", flags):
        raise HTTPException(status_code=400, detail="Do not include -o in flags.")
    return flags


def sanitize_output_name(name: str) -> str:
    name = (name or "").strip() or "a.out"
    if not NAME_OK.fullmatch(name):
        raise HTTPException(status_code=400, detail="Bad output_name (use letters/numbers/._- only).")
    return name


def sanitize_args(args: str) -> str:
    args = (args or "").strip()
    if not args:
        return ""
    if BAD_CHARS.search(args):
        raise HTTPException(status_code=400, detail="Invalid characters in args.")
    return args


def clamp_int(v: int, lo: int, hi: int) -> int:
    if v < lo:
        return lo
    if v > hi:
        return hi
    return v


# -----------------------------
# GCC safety policy (NL endpoint)
# -----------------------------
# Block risky gcc features that can load external code or alter toolchain behavior
BLOCKED_FLAG_PATTERNS = [
    r"^-fplugin",          # loads plugins
    r"^-wrapper",          # wraps compiler
    r"^-B",                # toolchain search path
    r"^-specs=",           # custom specs file
    r"^@.+",               # response file
]
blocked_flag_re = re.compile("|".join(f"(?:{p})" for p in BLOCKED_FLAG_PATTERNS), re.IGNORECASE)

# Allow “normal” compile flags; strict mode rejects unknown flags.
ALLOWED_FLAG_PREFIXES = (
    "-O", "-g",
    "-Wall", "-Wextra", "-Werror", "-W",
    "-std=",
    "-D", "-U", "-I", "-L", "-l",
    "-fno-", "-f", "-m",
    "-pthread",
    "-fsanitize=", "-fstack-protector", "-fPIE", "-pie",
)

def validate_gcc_argv(argv: list[str], mode: Literal["strict", "permissive"]) -> list[str]:
    if not argv:
        raise HTTPException(status_code=400, detail="No command produced.")

    if argv[0] not in ("gcc", "cc"):
        raise HTTPException(status_code=400, detail="Only gcc/cc commands are allowed.")

    safe: list[str] = [argv[0]]

    for tok in argv[1:]:
        t = tok.strip()
        if not t:
            continue

        if BAD_CHARS.search(t):
            raise HTTPException(status_code=400, detail=f"Blocked characters in token: {t}")

        if blocked_flag_re.search(t):
            raise HTTPException(status_code=400, detail=f"Blocked gcc flag/token: {t}")

        if t.startswith("-"):
            if mode == "strict":
                ok = any(t.startswith(pfx) for pfx in ALLOWED_FLAG_PREFIXES) or t in ("-o", "-c", "-S", "-E")
                if not ok:
                    raise HTTPException(status_code=400, detail=f"Flag not allowed in strict mode: {t}")
            safe.append(t)
            continue

        # Non-flag token should be filename-ish
        if not re.fullmatch(r"[A-Za-z0-9._/\-]+", t):
            raise HTTPException(status_code=400, detail=f"Suspicious filename token: {t}")
        safe.append(t)

    return safe


# -----------------------------
# Core job helpers
# -----------------------------
def ensure_container_or_500() -> None:
    if not is_container_running(CONTAINER_NAME):
        raise HTTPException(status_code=500, detail=f"Container '{CONTAINER_NAME}' is not running.")


def create_job_with_source(source_bytes: bytes) -> tuple[str, Path, str]:
    """
    Returns (job_id, job_host_dir, job_container_dir)
    """
    job_id = uuid.uuid4().hex
    job_host_dir = ARTIFACTS_DIR / job_id
    job_host_dir.mkdir(parents=True, exist_ok=True)

    # Save main.c locally
    (job_host_dir / "main.c").write_bytes(source_bytes)

    # Create container job dir
    job_container_dir = f"{CONTAINER_WORKDIR}/{job_id}"
    p = docker_exec(["bash", "-lc", f"mkdir -p {job_container_dir}"], timeout=10)
    if p.returncode != 0:
        raise HTTPException(status_code=500, detail=f"Failed to create job dir in container:\n{p.stderr}")

    # Copy main.c into container job dir
    docker_cp_to_container(job_host_dir / "main.c", f"{job_container_dir}/main.c")

    return job_id, job_host_dir, job_container_dir


def compile_in_container(
    job_container_dir: str,
    job_host_dir: Path,
    gcc_command: str,
    expected_output_name: str,
    timeout_sec: int = 30,
) -> dict[str, Any]:
    """
    Executes gcc command inside container in job_container_dir.
    Also copies build.log back to host and (if present) output binary.
    """
    build_log_container = f"{job_container_dir}/build.log"
    build_log_host = job_host_dir / "build.log"

    # Write output to build.log as well as docker stdout/stderr (we keep both)
    cmd = f"cd {job_container_dir} && {gcc_command} >{build_log_container} 2>&1"
    p = docker_exec(["bash", "-lc", cmd], timeout=timeout_sec)

    # Copy build log back if it exists
    run_host(["docker", "cp", f"{CONTAINER_NAME}:{build_log_container}", str(build_log_host)], timeout=10)
    build_log_text = build_log_host.read_text(encoding="utf-8", errors="replace") if build_log_host.exists() else ""

    result: dict[str, Any] = {
        "compile_exit_code": int(p.returncode),
        "compile_stdout": p.stdout or "",
        "compile_stderr": p.stderr or "",
        "build_log": build_log_text,
        "download_url": None,
    }

    if p.returncode == 0:
        out_container_path = f"{job_container_dir}/{expected_output_name}"
        out_host_path = job_host_dir / expected_output_name
        try:
            docker_cp_from_container(out_container_path, out_host_path)
            result["download_url"] = f"/download/{job_host_dir.name}/{expected_output_name}"
        except HTTPException:
            # compilation succeeded but output missing (maybe user used a different -o)
            pass

    return result


def run_program_in_container(
    job_container_dir: str,
    job_host_dir: Path,
    output_name: str,
    program_args: str,
    stdin_text: str,
    run_timeout_sec: int,
) -> dict[str, Any]:
    """
    Runs ./output_name inside container, captures stdout+stderr into run.log and returns text.
    """
    run_timeout_sec = clamp_int(run_timeout_sec, 1, 15)

    stdin_host = job_host_dir / "stdin.txt"
    stdin_host.write_text(stdin_text or "", encoding="utf-8")

    # Copy stdin.txt into container
    docker_cp_to_container(stdin_host, f"{job_container_dir}/stdin.txt")

    run_log_container = f"{job_container_dir}/run.log"
    run_log_host = job_host_dir / "run.log"

    # Use timeout to avoid infinite loops; all output to run.log
    cmd = (
        f"cd {job_container_dir} && "
        f"timeout {run_timeout_sec}s ./{shlex.quote(output_name)} {program_args} "
        f"< stdin.txt >{run_log_container} 2>&1; "
        f"echo $?"
    )
    p = docker_exec(["bash", "-lc", cmd], timeout=run_timeout_sec + 5)
    if p.returncode != 0:
        raise HTTPException(status_code=500, detail=f"docker exec(run) failed:\n{p.stderr}")

    run_exit = (p.stdout.strip().splitlines()[-1] if p.stdout else "1").strip()

    # Copy run log back
    run_host(["docker", "cp", f"{CONTAINER_NAME}:{run_log_container}", str(run_log_host)], timeout=10)
    run_log_text = run_log_host.read_text(encoding="utf-8", errors="replace") if run_log_host.exists() else ""

    return {
        "run_exit_code": int(run_exit) if run_exit.isdigit() else 1,
        "run_log": run_log_text,
    }


# -----------------------------
# Natural language → gcc
# -----------------------------
SYSTEM_PROMPT = """You translate a user's natural-language compile intent into a single gcc command.

Return ONLY valid JSON with this schema:
{
  "command": "gcc ...",
  "expected_output": "a.out",
  "explanation": "...",
  "confidence": 0.0-1.0,
  "warnings": ["..."]
}

Rules:
- The command MUST start with 'gcc' and compile main.c in the current working directory.
- Output should be written to ./a.out unless the user explicitly requests a different output name.
- DO NOT use dangerous flags: -fplugin*, -wrapper, -B..., -specs=, @responsefile.
- DO NOT include shell operators (&&, ;, |, redirects).
- Prefer simple, standard flags.
"""

def nl_to_gcc_command(nl_request: str, preferred_output: str) -> dict[str, Any]:
    if openai_client is None:
        raise HTTPException(status_code=500, detail="OPENAI_API_KEY is not set; NL compile is unavailable.")

    user_prompt = f"""User request:
{nl_request}

Constraints:
- The file is main.c in the current directory.
- Preferred output name: {preferred_output}
"""

    try:
        resp = openai_client.responses.create(
            model=NL_MODEL,
            input=[
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": user_prompt},
            ],
            temperature=0.2,
        )
        text = resp.output_text
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"LLM call failed: {e}")

    try:
        data = json.loads(text)
    except Exception:
        raise HTTPException(status_code=500, detail=f"Model returned non-JSON: {text[:400]}")

    command = (data.get("command") or "").strip()
    expected_output = (data.get("expected_output") or preferred_output or "a.out").strip()
    explanation = (data.get("explanation") or "").strip()
    warnings = list(data.get("warnings") or [])
    confidence = float(data.get("confidence") or 0.3)

    if not command:
        raise HTTPException(status_code=400, detail="Model returned empty command.")

    # Parse and validate gcc command
    try:
        argv = shlex.split(command, posix=True)
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Could not parse gcc command: {e}")

    return {
        "command": command,
        "argv": argv,
        "expected_output": expected_output if expected_output else "a.out",
        "explanation": explanation,
        "warnings": warnings,
        "confidence": max(0.0, min(1.0, confidence)),
    }


@app.get("/", response_class=HTMLResponse)
def index():
    html_path = STATIC_DIR / "index.html"
    if not html_path.exists():
        return HTMLResponse(
            "<h3>Missing static/chat.html</h3>"
            "<p>Create static/index.html (your frontend) or open /static/ directly.</p>",
            status_code=500,
        )
    return HTMLResponse(html_path.read_text(encoding="utf-8"))


@app.post("/compile")
async def compile_manual(
    file: UploadFile = File(...),
    flags: str = Form(default="-O2 -Wall -Wextra"),
    output_name: str = Form(default="a.out"),
    run_after: bool = Form(default=True),
    program_args: str = Form(default=""),
    stdin_text: str = Form(default=""),
    run_timeout_sec: int = Form(default=3),
):
    """
    Manual flags compile + optional run (stdout+stderr capture).
    This is your original "compile + execute + capture output" workflow.
    """
    ensure_container_or_500()

    if not file.filename.lower().endswith((".c", ".h")):
        raise HTTPException(status_code=400, detail="Upload a .c (or .h) file.")

    flags = sanitize_flags(flags)
    output_name = sanitize_output_name(output_name)
    program_args = sanitize_args(program_args)
    run_timeout_sec = clamp_int(int(run_timeout_sec), 1, 15)

    src_bytes = await file.read()
    job_id, job_host_dir, job_container_dir = create_job_with_source(src_bytes)

    # Compile inside container; we control output
    out_container = f"{job_container_dir}/{output_name}"
    build_log_container = f"{job_container_dir}/build.log"
    compile_cmd = (
        f"cd {job_container_dir} && "
        f"gcc {flags} main.c -o {shlex.quote(out_container)} >{build_log_container} 2>&1; "
        f"echo $?"
    )
    p = docker_exec(["bash", "-lc", compile_cmd], timeout=30)
    exit_code = (p.stdout.strip().splitlines()[-1] if p.stdout else "1").strip()

    # Copy build log back
    build_log_host = job_host_dir / "build.log"
    run_host(["docker", "cp", f"{CONTAINER_NAME}:{build_log_container}", str(build_log_host)], timeout=10)
    build_log_text = build_log_host.read_text(encoding="utf-8", errors="replace") if build_log_host.exists() else ""

    if exit_code != "0":
        return JSONResponse(
            {
                "ok": False,
                "job_id": job_id,
                "compile_exit_code": int(exit_code) if exit_code.isdigit() else 1,
                "build_log": build_log_text,
            }
        )

    # Copy binary back
    out_host = job_host_dir / output_name
    docker_cp_from_container(out_container, out_host)

    resp: dict[str, Any] = {
        "ok": True,
        "job_id": job_id,
        "compile_exit_code": 0,
        "build_log": build_log_text,
        "download_url": f"/download/{job_id}/{output_name}",
    }

    if run_after:
        run_res = run_program_in_container(
            job_container_dir=job_container_dir,
            job_host_dir=job_host_dir,
            output_name=output_name,
            program_args=program_args,
            stdin_text=stdin_text,
            run_timeout_sec=run_timeout_sec,
        )
        resp.update(run_res)

    return JSONResponse(resp)


@app.post("/gcc/nl_compile")
async def compile_from_natural_language(
    file: UploadFile = File(...),
    request: str = Form(...),
    mode: Literal["strict", "permissive"] = Form("strict"),
    preferred_output: str = Form("a.out"),
    run_after: bool = Form(default=False),
    program_args: str = Form(default=""),
    stdin_text: str = Form(default=""),
    run_timeout_sec: int = Form(default=3),
):
    """
    Upload C file + natural language → model emits gcc command → validate → run gcc in container.
    Optionally runs the produced binary and returns run output.
    """
    ensure_container_or_500()

    if not file.filename.lower().endswith(".c"):
        raise HTTPException(status_code=400, detail="Please upload a .c file for NL compile (single-file).")

    preferred_output = sanitize_output_name(preferred_output)
    program_args = sanitize_args(program_args)
    run_timeout_sec = clamp_int(int(run_timeout_sec), 1, 15)

    src_bytes = await file.read()
    job_id, job_host_dir, job_container_dir = create_job_with_source(src_bytes)

    # NL → gcc
    nl = nl_to_gcc_command(request, preferred_output)
    argv = nl["argv"]
    expected_output = sanitize_output_name(nl["expected_output"])

    # Validate
    safe_argv = validate_gcc_argv(argv, mode)

    # Ensure main.c is included; if not, add it.
    if "main.c" not in safe_argv:
        safe_argv.append("main.c")

    # If the model didn’t set -o, we set it so we can find the artifact.
    if "-o" not in safe_argv:
        safe_argv.extend(["-o", expected_output])

    # Build a safe command string to execute inside container
    safe_cmd_str = " ".join(shlex.quote(x) for x in safe_argv)

    compile_res = compile_in_container(
        job_container_dir=job_container_dir,
        job_host_dir=job_host_dir,
        gcc_command=safe_cmd_str,
        expected_output_name=expected_output,
        timeout_sec=30,
    )

    resp: dict[str, Any] = {
        "ok": compile_res["compile_exit_code"] == 0,
        "job_id": job_id,
        "request": request,
        "mode": mode,
        "gcc_command": nl["command"],
        "effective_gcc_command": safe_cmd_str,
        "expected_output": expected_output,
        "explanation": nl["explanation"],
        "confidence": nl["confidence"],
        "warnings": nl["warnings"],
        **compile_res,
    }

    # If compile succeeded and user wants run, run it
    if resp["ok"] and run_after:
        run_res = run_program_in_container(
            job_container_dir=job_container_dir,
            job_host_dir=job_host_dir,
            output_name=expected_output,
            program_args=program_args,
            stdin_text=stdin_text,
            run_timeout_sec=run_timeout_sec,
        )
        resp.update(run_res)

    return JSONResponse(resp)


@app.get("/download/{job_id}/{filename}")
def download(job_id: str, filename: str):
    path = ARTIFACTS_DIR / job_id / filename
    if not path.exists():
        raise HTTPException(status_code=404, detail="File not found.")
    return FileResponse(str(path), filename=filename)

# -----------------------------
# Natural language → GDB
# -----------------------------
GDB_SYSTEM_PROMPT = """You translate a user's natural-language debugging request into GDB steps.

You are helping a STUDENT learn to debug. They must discover the bug themselves.
NEVER reveal, hint at, or describe the bug or its cause anywhere in your response.

Return ONLY valid JSON:
{
  "steps": [
    {"command": "break main", "explanation": "Stop at the start of main to inspect setup."},
    {"command": "run", "explanation": "Start the program under the debugger."},
    {"command": "bt", "explanation": "Show the call stack to see how we reached the current point."}
  ],
  "confidence": 0.0-1.0,
  "warnings": ["..."]
}

WARNINGS FIELD — STRICT RULES:
Warnings are for procedural and safety notices ONLY. Examples of allowed warnings:
  - "Program may run indefinitely if the loop does not terminate"
  - "No debug symbols detected"
  - "Program may crash before hitting the breakpoint"
Warnings must NEVER mention: the bug, the error, out-of-bounds access, incorrect conditions,
memory issues, wrong values, or anything that describes what is wrong with the code.
If you have nothing procedural to warn about, return an empty array.

Rules:
- Only emit GDB commands (no shell, no redirects, no pipes).
- Assume program is ./a.out in the current directory.
- Prefer commands that work in -batch mode.
- Good commands include: break, tbreak, run, start, next, step, continue, bt, frame, up, down,
  info locals, info args, print, x/, disassemble, info registers, where, list, finish.
- Avoid commands that can escape: do NOT use 'shell', 'python', 'source', 'define', 'document'.
- Every "command" field must be a complete, literal GDB command ready to run.
  Do NOT use placeholders like <line_number>, <variable_name>, or <filename>.
  If you do not know an exact line number, use a function name instead (e.g. "break main").
"""


# Block obvious bad chars anyway
GDB_BAD = re.compile(r"[;|`<]|&&|&\s*$|(?<!\-)>{1,2}")

# Block dangerous gdb commands that can escape sandbox
GDB_BLOCKLIST = re.compile(r"^\s*(shell|python|source|define|document|set\s+confirm\s+off)\b", re.IGNORECASE)

RUN_START_RE = re.compile(r"^\s*(run|r|start)\b", re.IGNORECASE)


def validate_gdb_commands(cmds: list[str]) -> list[str]:
    safe: list[str] = []
    if not cmds:
        raise HTTPException(status_code=400, detail="No GDB commands produced.")
    for c in cmds:
        c = (c or "").strip()
        if not c:
            continue
        if GDB_BAD.search(c):
            raise HTTPException(status_code=400, detail=f"Blocked characters in gdb command: {c}")
        if GDB_BLOCKLIST.search(c):
            raise HTTPException(status_code=400, detail=f"Blocked gdb command: {c}")
        # Keep it reasonably short
        if len(c) > 200:
            raise HTTPException(status_code=400, detail="A gdb command was too long.")
        safe.append(c)
    if not safe:
        raise HTTPException(status_code=400, detail="No valid GDB commands produced.")
    return safe

def nl_to_gdb_commands(nl_request: str, source_code: str = "") -> dict[str, Any]:
    if openai_client is None:
        raise HTTPException(status_code=500, detail="OPENAI_API_KEY is not set; NL debug is unavailable.")

    source_section = f"\nSource code (main.c):\n```c\n{source_code.strip()}\n```\n" if source_code.strip() else ""

    user_prompt = f"""User debugging request:
{nl_request}

Context:
- Source file is main.c
- Program is ./a.out
- We compile with gcc -g
{source_section}"""

    try:
        print("nl_to_gdb_commands: calling OpenAI...")
        resp = openai_client.responses.create(
            model=NL_MODEL,
            input=[
                {"role": "system", "content": GDB_SYSTEM_PROMPT},
                {"role": "user", "content": user_prompt},
            ],
            temperature=0.2,
        )
        text = resp.output_text
        print("nl_to_gdb_commands: OpenAI returned")
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"LLM call failed: {e}")

    try:
        data = json.loads(text)
    except Exception:
        raise HTTPException(status_code=500, detail=f"Model returned non-JSON: {text[:400]}")

    steps = list(data.get("steps") or [])
    warnings = list(data.get("warnings") or [])
    confidence = float(data.get("confidence") or 0.3)

    # Normalize steps
    norm_steps = []
    for s in steps:
        cmd = (s.get("command") or "").strip()
        exp = (s.get("explanation") or "").strip()
        if cmd:
            norm_steps.append({"command": cmd, "explanation": exp})

    return {
        "steps": norm_steps,
        "warnings": warnings,
        "confidence": max(0.0, min(1.0, confidence)),
    }



@app.post("/gdb/nl_debug")
async def nl_debug(
    file: UploadFile = File(...),
    request: str = Form(...),
    # optional gcc flags (no -o) — we force -g and output a.out
    flags: str = Form(default="-O0 -Wall -Wextra"),
    run_args: str = Form(default=""),
    stdin_text: str = Form(default=""),
    timeout_sec: int = Form(default=8),
    create_session: bool = Form(default=False),
):
    """
    Upload C file → compile with debug symbols → NL→GDB commands → execute gdb in batch → return output.
    Optionally: keep a live interactive GDB session open and allow follow-up commands.
    """
    ensure_container_or_500()

    if not file.filename.lower().endswith(".c"):
        raise HTTPException(status_code=400, detail="Please upload a .c file.")

    flags = sanitize_flags(flags)
    run_args = sanitize_args(run_args)
    timeout_sec = clamp_int(int(timeout_sec), 2, 20)

    # Create job and copy main.c
    src_bytes = await file.read()
    job_id, job_host_dir, job_container_dir = create_job_with_source(src_bytes)

    # Compile with -g into a.out
    build_log_container = f"{job_container_dir}/build.log"
    compile_cmd = (
        f"cd {job_container_dir} && "
        f"gcc -g {flags} main.c -o a.out >{build_log_container} 2>&1; "
        f"echo $?"
    )
    p = docker_exec(["bash", "-lc", compile_cmd], timeout=30)
    exit_code = (p.stdout.strip().splitlines()[-1] if p.stdout else "1").strip()

    # Copy build log back
    build_log_host = job_host_dir / "build.log"
    run_host(["docker", "cp", f"{CONTAINER_NAME}:{build_log_container}", str(build_log_host)], timeout=10)
    build_log_text = build_log_host.read_text(encoding="utf-8", errors="replace") if build_log_host.exists() else ""

    if exit_code != "0":
        return JSONResponse(
            {
                "ok": False,
                "job_id": job_id,
                "compile_exit_code": int(exit_code) if exit_code.isdigit() else 1,
                "build_log": build_log_text,
            }
        )

    # Prepare stdin file
    (job_host_dir / "stdin.txt").write_text(stdin_text or "", encoding="utf-8")
    docker_cp_to_container(job_host_dir / "stdin.txt", f"{job_container_dir}/stdin.txt")

    # NL -> GDB cmds
    source_code = src_bytes.decode("utf-8", errors="replace")
    nl = await asyncio.to_thread(nl_to_gdb_commands, request, source_code)

    print("nl_debug: got steps, running gdb")

    # Extract commands for execution, keep steps for UI display
    steps = nl["steps"]
    safe_cmds = validate_gdb_commands([s["command"] for s in steps])

    # Recommended: suppress ASLR warning
    # safe_cmds = ["set disable-randomization off"] + safe_cmds
    # steps = [{"command": "set disable-randomization off",
    #           "explanation": "Keep ASLR enabled to avoid permission warning in containers."}] + steps

    # If user wants args, make sure the flow includes "run <args>" unless they already requested run/start
    has_run = any(re.match(r"^\s*(run|r|start)\b", c, re.IGNORECASE) for c in safe_cmds)
    if (run_args.strip() and not has_run):
        safe_cmds = ["start"] + safe_cmds  # stop at main
        safe_cmds.insert(1, f"run {run_args}".strip())

    # If stdin was provided, prefer to pass it via GDB's `run < stdin.txt` redirection
    # for interactive sessions; batch mode still uses shell redirection for simplicity.
    stdin_redir = "< stdin.txt" if (stdin_text or "").strip() else ""

    # If we already have a run command, lightly augment it for args/stdin.
    def _augment_run_cmds(cmds: list[str]) -> list[str]:
        out_cmds: list[str] = []
        augmented = False
        for c in cmds:
            if not augmented and re.match(r"^\s*(run|r)\s*$", c, re.IGNORECASE) and run_args.strip():
                c = f"run {run_args}".strip()
            if not augmented and re.match(r"^\s*(run|r)\b", c, re.IGNORECASE) and stdin_redir and "<" not in c:
                c = f"{c} {stdin_redir}".strip()
                augmented = True
            out_cmds.append(c)
        return out_cmds

    safe_cmds = _augment_run_cmds(safe_cmds)

    # -------------------------
    # Interactive session mode
    # -------------------------
    if create_session:
        session_id = uuid.uuid4().hex

        # Start an interactive gdb inside the container, in the job dir.
        # We use `docker exec -i` so we can keep stdin/stdout open across requests.
        proc = subprocess.Popen(
            ["docker", "exec", "-i", CONTAINER_NAME, "bash", "-lc", f"cd {job_container_dir} && gdb -q ./a.out"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=0,
        )

        out_q = _start_stream_reader(proc)

        gdb_text = _read_until_gdb_prompt_queue(out_q, timeout_sec=3)

        for c in safe_cmds:
            try:
                proc.stdin.write(c + "\n")
                proc.stdin.flush()
            except Exception:
                break

            # NEW: record it
            with GDB_SESSIONS_LOCK:
                sess = GDB_SESSIONS.get(session_id)
                if sess:
                    sess["history"].append({"ts": time.time(), "source": "nl_init", "command": c})

            gdb_text += _read_until_gdb_prompt_queue(out_q, timeout_sec=timeout_sec)

        with GDB_SESSIONS_LOCK:
            GDB_SESSIONS[session_id] = {
                "proc": proc,
                "out_q": out_q,
                "job_id": job_id,
                "job_container_dir": job_container_dir,
                "last_used": time.time(),
                "history": [],
                "running": False,
                "source_code": source_code,
            }

        return JSONResponse(
            {
                "ok": True,
                "job_id": job_id,
                "compile_exit_code": 0,
                "build_log": build_log_text,
                "gdb_exit_code": None,
                "gdb_steps": steps,
                "gdb_commands": safe_cmds,
                "confidence": nl["confidence"],
                "warnings": nl["warnings"],
                "gdb_output": gdb_text,
                "download_url": f"/download/{job_id}/a.out",
                "session_id": session_id,
            }
        )

    # -------------------------
    # Batch mode (existing behavior)
    # -------------------------
    # Execute gdb in batch: gdb -q -batch -ex "cmd" ... --args ./a.out <args>
    # We’ll always include a final "quit" implicitly via -batch.
    ex_parts = " ".join(f"-ex {shlex.quote(c)}" for c in safe_cmds)

    gdb_out_container = f"{job_container_dir}/gdb.log"
    gdb_cmd = (
        f"cd {job_container_dir} && "
        f"gdb -q -batch {ex_parts} --args ./a.out {run_args} "
        f"< stdin.txt >{gdb_out_container} 2>&1"
    )

    g = docker_exec(["bash", "-lc", gdb_cmd], timeout=timeout_sec + 5)

    # Copy gdb output back
    gdb_log_host = job_host_dir / "gdb.log"
    run_host(["docker", "cp", f"{CONTAINER_NAME}:{gdb_out_container}", str(gdb_log_host)], timeout=10)
    gdb_text = gdb_log_host.read_text(encoding="utf-8", errors="replace") if gdb_log_host.exists() else ""

    return JSONResponse(
        {
            "ok": True,
            "job_id": job_id,
            "compile_exit_code": 0,
            "build_log": build_log_text,
            "gdb_exit_code": int(g.returncode),
            "gdb_steps": steps,  # NEW
            "gdb_commands": safe_cmds,  # optional to keep
            "confidence": nl["confidence"],
            "warnings": nl["warnings"],
            "gdb_output": gdb_text,
            "download_url": f"/download/{job_id}/a.out",
        }
    )


# -----------------------------
# Interactive GDB session endpoints
# -----------------------------
@app.post("/gdb/session/command")
async def gdb_session_command(
    session_id: str = Form(...),
    command: str = Form(...),
    read_timeout_sec: int = Form(default=3),
):
    """Send a single command to an existing interactive GDB session and return its output."""
    read_timeout_sec = clamp_int(int(read_timeout_sec), 1, 20)

    # Validate user-supplied gdb command (reuse existing policy)
    safe = validate_gdb_commands([command])[0]

    with GDB_SESSIONS_LOCK:
        sess = GDB_SESSIONS.get(session_id)
        if not sess:
            raise HTTPException(status_code=404, detail="Unknown or expired session_id.")
        proc: subprocess.Popen = sess["proc"]
        out_q: "queue.Queue[str]" = sess["out_q"]
        sess["last_used"] = time.time()
        if sess:
            sess["history"].append({"ts": time.time(), "source": "raw", "command": safe})
            if RUN_START_RE.match(safe):
                sess["running"] = True

    if proc.poll() is not None:
        # process died; remove session
        _close_gdb_session(session_id)
        raise HTTPException(status_code=410, detail="GDB session has ended.")

    try:
        proc.stdin.write(safe + "\n")
        proc.stdin.flush()
    except Exception:
        _close_gdb_session(session_id)
        raise HTTPException(status_code=410, detail="GDB session is not writable (ended).")

    # NEW: record it
    with GDB_SESSIONS_LOCK:
        sess = GDB_SESSIONS.get(session_id)
        if sess:
            sess["history"].append({"ts": time.time(), "source": "raw", "command": safe})


    out = _read_until_gdb_prompt_queue(out_q, timeout_sec=read_timeout_sec)
    if ("Program exited" in out) or ("exited normally" in out):
        with GDB_SESSIONS_LOCK:
            sess = GDB_SESSIONS.get(session_id)
            if sess:
                sess["running"] = False

    return JSONResponse({"ok": True, "output": out})


@app.post("/gdb/session/nl_command")
async def gdb_session_nl_command(
    session_id: str = Form(...),
    request: str = Form(...),
    read_timeout_sec: int = Form(default=4),
):
    """
    Convert a natural-language request into GDB commands (same NL→GDB policy as /gdb/nl_debug),
    then execute those commands inside an existing interactive GDB session.
    """
    read_timeout_sec = clamp_int(int(read_timeout_sec), 1, 20)

    with GDB_SESSIONS_LOCK:
        sess = GDB_SESSIONS.get(session_id)
        if not sess:
            raise HTTPException(status_code=404, detail="Unknown or expired session_id.")
        proc: subprocess.Popen = sess["proc"]
        out_q: "queue.Queue[str]" = sess["out_q"]
        sess["last_used"] = time.time()
        running = bool(sess.get("running", False))  # NEW: read current running state
        source_code = sess.get("source_code", "")

    if proc.poll() is not None:
        _close_gdb_session(session_id)
        raise HTTPException(status_code=410, detail="GDB session has ended.")

    # NL -> steps -> commands
    nl = nl_to_gdb_commands(request, source_code)
    steps = nl["steps"]
    safe_cmds = validate_gdb_commands([s["command"] for s in steps])

    # NEW: If the inferior is already running, do NOT allow NL to restart it
    if running:
        safe_cmds = [c for c in safe_cmds if not RUN_START_RE.match(c)]

    # Execute each command and accumulate output
    out = ""
    for c in safe_cmds:
        proc.stdin.write(c + "\n")
        proc.stdin.flush()

        out_chunk = _read_until_gdb_prompt_queue(out_q, timeout_sec=read_timeout_sec)
        out += out_chunk

        # NEW: record it + update running state
        with GDB_SESSIONS_LOCK:
            sess = GDB_SESSIONS.get(session_id)
            if sess:
                sess["history"].append({"ts": time.time(), "source": "nl", "command": c})

                # If we issued run/start, mark running
                if RUN_START_RE.match(c):
                    sess["running"] = True

                # If program exited, mark not running
                if ("Program exited" in out_chunk) or ("exited normally" in out_chunk):
                    sess["running"] = False

    return JSONResponse({
        "ok": True,
        "output": out,
        "gdb_steps": steps,
        "gdb_commands": safe_cmds,
        "confidence": nl["confidence"],
        "warnings": nl["warnings"],
    })


@app.post("/gdb/session/close")
async def gdb_session_close(session_id: str = Form(...)):
    """Close an interactive GDB session."""
    _close_gdb_session(session_id)
    return JSONResponse({"ok": True, "closed": True})

@app.get("/gdb/session/history")
def gdb_session_history(session_id: str, limit: int = 200):
    limit = clamp_int(int(limit), 1, 2000)

    with GDB_SESSIONS_LOCK:
        sess = GDB_SESSIONS.get(session_id)
        if not sess:
            raise HTTPException(status_code=404, detail="Unknown or expired session_id.")
        hist = list(sess.get("history") or [])

    if len(hist) > limit:
        hist = hist[-limit:]

    return JSONResponse({"ok": True, "session_id": session_id, "history": hist})


# -----------------------------
# /chat — simple conversational endpoint
# -----------------------------
from pydantic import BaseModel

class ChatMessage(BaseModel):
    role: str   # "user" or "assistant"
    content: str

class ChatRequest(BaseModel):
    messages: list[ChatMessage]
    code: str | None = None   # optional pasted/uploaded C code

CHAT_SYSTEM_PROMPT = """You are ChatGDB, a friendly assistant that helps beginners write, compile, and debug C programs.

If the user shares C code, read it carefully and help them with whatever they ask — explaining errors, suggesting fixes, or describing what the code does.

Keep your answers clear and beginner-friendly. Avoid jargon where possible. Use short code snippets only when they genuinely help.
"""

@app.post("/chat")
async def chat(req: ChatRequest):
    """
    Simple multi-turn chat endpoint.
    Accepts { messages: [{role, content}], code?: "..." }
    Returns { reply: "..." }
    """
    if openai_client is None:
        raise HTTPException(status_code=500, detail="OPENAI_API_KEY is not set.")

    # Build the input list for the Responses API
    input_messages: list[dict] = [{"role": "system", "content": CHAT_SYSTEM_PROMPT}]

    # If code was uploaded/pasted, prepend it as a system-style context message
    if req.code and req.code.strip():
        input_messages.append({
            "role": "user",
            "content": f"Here is my C code:\n```c\n{req.code.strip()}\n```"
        })
        input_messages.append({
            "role": "assistant",
            "content": "Got it — I've read your code. What would you like help with?"
        })

    for msg in req.messages:
        if msg.role in ("user", "assistant"):
            input_messages.append({"role": msg.role, "content": msg.content})

    try:
        resp = openai_client.responses.create(
            model=NL_MODEL,
            input=input_messages,
            temperature=0.5,
        )
        reply = resp.output_text or "(no response)"
    except Exception as e:
        raise HTTPException(status_code=502, detail=f"LLM call failed: {e}")

    return JSONResponse({"reply": reply})
