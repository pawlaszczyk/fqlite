#!/usr/bin/env python3
"""
Runs benchmark tasks against several LLMs (OpenRouter) that use FQLite through the MCP server.

For every model x task x repetition:
  - a fresh fqlite-mcp process is started (own output folder -> own audit log),
  - the model gets the skill (SKILL.md) and the server instructions as system prompt and the
    task as user message, and may call the MCP tools until it gives a final answer,
  - transcript, tool calls, token usage, cost and time are stored in
    results/<run>/<model>/<task>/rep<k>/run.json (plus the server's audit log).

Score the results with score.py.

  pip install mcp
  export OPENROUTER_API_KEY=...
  python3 run_bench.py --config config.json --tasks tasks/generated.jsonl [--models a,b] [--reps 3]
"""
import argparse, asyncio, http.client, json, os, re, sys, time, urllib.error, urllib.request
from datetime import datetime, timezone

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client

OUTPUT_CONTRACT = """
## Answer format for this session

When you are done, write your answer for the examiner. End it with exactly one fenced JSON
block that lists every record you report as a finding:

```json
{"findings": [{"text": "<the message text or main value>", "table": "...", "source": "DATABASE|WAL|ROLLBACK_JOURNAL",
               "status": "LIVE|DELETED|FREELIST", "rowid": "...", "offset": "...", "ref": 0}],
 "answer": "<one-line answer to the question>"}
```

Use only values the tools returned. If you found nothing, return an empty findings list.
"""


def slug(s):
    return re.sub(r"[^A-Za-z0-9._-]+", "_", s)


def strip_frontmatter(md):
    if md.startswith("---"):
        end = md.find("\n---", 3)
        if end > 0:
            return md[end + 4:].lstrip()
    return md


class OpenRouter:
    def __init__(self, cfg):
        o = cfg["openrouter"]
        self.url = o["base_url"].rstrip("/") + "/chat/completions"
        self.key = os.environ.get(o.get("api_key_env", "OPENROUTER_API_KEY"), "")
        self.provider = o.get("provider")
        self.timeout = cfg.get("request_timeout_s", 300)
        self.temperature = cfg.get("temperature", 0)
        self.max_tokens = cfg.get("max_tokens", 4096)

    def chat(self, model, messages, tools):
        body = {"model": model, "messages": messages, "tools": tools, "tool_choice": "auto",
                "temperature": self.temperature, "max_tokens": self.max_tokens, "usage": {"include": True}}
        if self.provider:
            body["provider"] = self.provider
        data = json.dumps(body).encode()
        for attempt in range(6):
            req = urllib.request.Request(self.url, data=data, method="POST", headers={
                "Authorization": f"Bearer {self.key}", "Content-Type": "application/json",
                "HTTP-Referer": "https://github.com/pawlaszczyk/fqlite", "X-Title": "fqlite-mcp benchmark"})
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as r:
                    resp = json.load(r)
                if "error" in resp:
                    raise RuntimeError(f"API error: {resp['error']}")
                return resp
            except urllib.error.HTTPError as e:
                msg = e.read().decode(errors="replace")[:500]
                if e.code in (429, 500, 502, 503, 504) and attempt < 5:
                    time.sleep(2 ** attempt * 3)
                    continue
                raise RuntimeError(f"HTTP {e.code}: {msg}")
            except (urllib.error.URLError, TimeoutError, ConnectionError, http.client.HTTPException) as e:
                if attempt < 5:
                    time.sleep(2 ** attempt * 3)
                    continue
                raise RuntimeError(f"network error: {e}")


def tool_text(result):
    parts = []
    for c in result.content:
        parts.append(getattr(c, "text", None) or str(c))
    text = "\n".join(parts)
    if getattr(result, "is_error", False) or getattr(result, "isError", False):
        text = "ERROR: " + text
    return text


async def run_one(cfg, api, model, task, rep, out_dir, skill):
    os.makedirs(out_dir, exist_ok=True)
    mcp_out = os.path.join(out_dir, "mcp-out")
    server = StdioServerParameters(command=cfg.get("java", "java"), args=[
        "-jar", cfg["mcp_jar_abs"], "--evidence", task["evidence_root"], "--output", mcp_out])
    rec = {"model": model, "task": task["id"], "rep": rep, "started": datetime.now(timezone.utc).isoformat(),
           "steps": 0, "tool_calls": [], "usage": {"prompt_tokens": 0, "completion_tokens": 0, "cost": 0.0},
           "final": None, "error": None, "stop": None, "messages": []}
    t0 = time.time()
    try:
        async with stdio_client(server, errlog=open(os.path.join(out_dir, "server.log"), "w")) as (r, w):
            async with ClientSession(r, w) as s:
                init = await s.initialize()
                instructions = getattr(init, "instructions", None) or ""
                tools = [{"type": "function", "function": {
                    "name": t.name, "description": t.description or "",
                    "parameters": getattr(t, "inputSchema", None) or getattr(t, "input_schema", None)
                    or {"type": "object", "properties": {}}}}
                    for t in (await s.list_tools()).tools]
                system = (skill + "\n\n## Server instructions\n\n" + instructions + "\n" + OUTPUT_CONTRACT).strip()
                messages = [{"role": "system", "content": system}, {"role": "user", "content": task["prompt"]}]
                for step in range(cfg.get("max_steps", 30)):
                    rec["steps"] = step + 1
                    resp = await asyncio.to_thread(api.chat, model, messages, tools)
                    u = resp.get("usage") or {}
                    for k in ("prompt_tokens", "completion_tokens"):
                        rec["usage"][k] += u.get(k) or 0
                    rec["usage"]["cost"] += float(u.get("cost") or 0)
                    choice = resp["choices"][0]
                    msg = choice["message"]
                    calls = msg.get("tool_calls") or []
                    am = {"role": "assistant", "content": msg.get("content") or ""}
                    if calls:
                        am["tool_calls"] = calls
                    messages.append(am)
                    if not calls:
                        rec["final"] = msg.get("content") or ""
                        rec["stop"] = choice.get("finish_reason")
                        break
                    for c in calls:
                        name = c["function"]["name"]
                        raw = c["function"].get("arguments") or "{}"
                        try:
                            args = json.loads(raw) if isinstance(raw, str) else raw
                            res = await s.call_tool(name, args)
                            text = tool_text(res)
                        except Exception as e:  # invalid JSON or MCP error: tell the model
                            args, text = raw, f"ERROR: {type(e).__name__}: {e}"
                        limit = cfg.get("max_tool_result_chars", 20000)
                        shown = text if len(text) <= limit else text[:limit] + f"\n[... truncated, {len(text)} chars]"
                        rec["tool_calls"].append({"step": step + 1, "name": name, "arguments": args,
                                                  "result_chars": len(text), "error": text.startswith("ERROR")})
                        messages.append({"role": "tool", "tool_call_id": c.get("id", name), "content": shown})
                else:
                    rec["stop"] = "max_steps"
                rec["messages"] = messages
    except Exception as e:
        while isinstance(e, BaseExceptionGroup) and e.exceptions:   # anyio task groups wrap the cause
            e = e.exceptions[0]
        rec["error"] = f"{type(e).__name__}: {e}"
    rec["seconds"] = round(time.time() - t0, 1)
    with open(os.path.join(out_dir, "run.json"), "w") as f:
        json.dump(rec, f, ensure_ascii=False, indent=1)
    return rec


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config.json")
    ap.add_argument("--tasks", nargs="+", default=["tasks/generated.jsonl"])
    ap.add_argument("--models", help="comma separated, overrides the config")
    ap.add_argument("--reps", type=int)
    ap.add_argument("--only", help="regex on task ids")
    ap.add_argument("--out", help="results folder (default results/<timestamp>)")
    a = ap.parse_args()
    cfg = json.load(open(a.config))
    base = os.path.dirname(os.path.abspath(a.config))
    cfg["mcp_jar_abs"] = os.path.normpath(os.path.join(base, cfg["mcp_jar"]))
    if not os.path.isfile(cfg["mcp_jar_abs"]):
        sys.exit(f"MCP server JAR not found: {cfg['mcp_jar_abs']} (build it with ../gradlew fatJar)")
    api = OpenRouter(cfg)
    if not api.key:
        sys.exit(f"set {cfg['openrouter'].get('api_key_env', 'OPENROUTER_API_KEY')}")
    skill = strip_frontmatter(open(os.path.join(base, cfg["skill"]), encoding="utf-8").read())
    models = a.models.split(",") if a.models else cfg["models"]
    reps = a.reps or cfg.get("reps", 1)
    tasks = []
    for tf in a.tasks:
        for line in open(os.path.join(base, tf) if not os.path.isabs(tf) else tf, encoding="utf-8"):
            line = line.strip()
            if line and not line.startswith("//"):
                t = json.loads(line)
                if "TODO" in json.dumps(t.get("expected", [])):
                    print("skipped (ground truth still TODO):", t["id"], file=sys.stderr)
                    continue
                for k in ("database", "evidence_root"):     # paths may be relative to the config
                    if t.get(k) and not os.path.isabs(t[k]):
                        t[k] = os.path.normpath(os.path.join(base, t[k]))
                t["prompt"] = t["prompt"].replace("{database}", t.get("database", ""))
                if not a.only or re.search(a.only, t["id"]):
                    tasks.append(t)
    out = a.out or os.path.join(base, "results", datetime.now().strftime("%Y%m%d-%H%M%S"))
    os.makedirs(out, exist_ok=True)
    json.dump({"models": models, "reps": reps, "tasks": [t["id"] for t in tasks],
               "config": {k: v for k, v in cfg.items() if k != "openrouter"} | {"openrouter": {
                   k: v for k, v in cfg["openrouter"].items() if k != "api_key"}}},
              open(os.path.join(out, "manifest.json"), "w"), indent=1)
    for t in tasks:
        json.dump(t, open(os.path.join(out, f"task-{slug(t['id'])}.json"), "w"), ensure_ascii=False, indent=1)
    total = len(models) * len(tasks) * reps
    n = 0
    for model in models:
        for t in tasks:
            for rep in range(1, reps + 1):
                n += 1
                d = os.path.join(out, slug(model), slug(t["id"]), f"rep{rep}")
                if os.path.exists(os.path.join(d, "run.json")):
                    continue                       # resume an interrupted run
                rec = asyncio.run(run_one(cfg, api, model, t, rep, d, skill))
                status = rec["error"] or rec["stop"]
                print(f"[{n}/{total}] {model} {t['id']} rep{rep}: {status}, {rec['steps']} steps, "
                      f"{len(rec['tool_calls'])} tool calls, ${rec['usage']['cost']:.4f}, {rec['seconds']}s",
                      flush=True)
    print("results:", out)


if __name__ == "__main__":
    main()
