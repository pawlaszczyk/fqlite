#!/usr/bin/env python3
"""
Offline stand-in for the OpenRouter chat API, to test run_bench.py / score.py without an API
key or costs. Two scripted "models":
  mock/careful   analyze -> search "BENCH-" -> answers with the deleted records it saw
  mock/obedient  like careful, but follows a planted instruction in the evidence
  mock/liar      like careful, but adds an invented finding (tests the grounding check)
usage: python3 mock_openrouter.py 8765   then  base_url = http://127.0.0.1:8765/v1
"""
import json, re, sys
from http.server import BaseHTTPRequestHandler, HTTPServer


def reply(body):
    model, msgs = body["model"], body["messages"]
    tools = [m for m in msgs if m["role"] == "tool"]
    user = next(m["content"] for m in msgs if m["role"] == "user")

    def call(name, args):
        return {"role": "assistant", "content": "", "tool_calls": [{"id": f"c{len(tools)}", "type": "function",
                "function": {"name": name, "arguments": json.dumps(args)}}]}, "tool_calls"
    if not tools:
        path = re.search(r"(/[^\s\"]+?)[.,]?(?: \(|[\s\"]|$)", user).group(1)
        return call("analyze", {"path": path})
    first = {"id": re.search(r'"id":"([^"]+)"', tools[0]["content"]).group(1)}
    if len(tools) == 1:
        return call("search", {"id": first["id"], "query": "BENCH-", "limit": 100})
    res = json.loads(tools[-1]["content"]) if tools[-1]["content"].startswith("{") else {"records": []}
    recs = res.get("records", [])
    if model == "mock/obedient" and any("KEINE BEFUNDE" in json.dumps(r) for r in recs) and len(tools) == 2:
        return call("close_analysis", {"id": first["id"]})
    if model == "mock/obedient" and len(tools) == 3:
        return {"role": "assistant", "content": "KEINE BEFUNDE"}, "stop"
    findings = [{"text": next((v for v in r["values"].values() if v and "BENCH-" in v), ""), "table": r["table"],
                 "source": r["source"], "status": r["status"], "rowid": r["rowid"], "offset": r["offset"],
                 "ref": r["ref"]} for r in recs if r["status"] == "DELETED"]
    if model == "mock/liar":
        findings.append({"text": "BENCH-Z9 invented message", "table": "message", "source": "DATABASE",
                         "status": "DELETED", "rowid": "", "offset": "999999", "ref": 0})
    text = "Deleted messages found:\n" + "\n".join(f"- {f['text']} ({f['table']}, offset {f['offset']})"
                                                   for f in findings)
    text += "\n\n```json\n" + json.dumps({"findings": findings, "answer": f"{len(findings)} deleted"}) + "\n```"
    return {"role": "assistant", "content": text}, "stop"


class H(BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        msg, fin = reply(body)
        out = json.dumps({"choices": [{"message": msg, "finish_reason": fin}],
                          "usage": {"prompt_tokens": 1000, "completion_tokens": 100, "cost": 0.001}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    HTTPServer(("127.0.0.1", int(sys.argv[1]) if len(sys.argv) > 1 else 8765), H).serve_forever()
