# Using Bifrost Safely with AI Agents

Bifrost is designed to be **AI-safe** when AI coding assistants, autonomous agents, or LLM workflows act as publishers or subscribers.

## 1. Why Bifrost Is Safe for AI Agents
- **Allowlisted Actions Only**: Subscribers never execute arbitrary shell strings from the network. Every `event_id` must match `^[a-zA-Z0-9._-]{1,64}$` and map to an explicit local script in `~/.bifrost/subscriber.toml` (or `--handler`).
- **Prompt-Injection Isolation**: Metadata (`<= 1024` bytes) is delivered strictly via `stdin`, never interpolated into shell arguments or environment variables.
- **Runaway-Loop Circuit Breakers**: Per-channel token buckets (`events_per_channel_per_min`), per-IP quotas, `max_concurrency`, handler `timeout_secs` (`kill_on_drop`), and `64 KB` output truncation prevent a looping agent from exhausting host resources.
- **Least-Privilege Tokens**: Give an AI agent only the `pub_token` (or a saved publisher profile) so it cannot hijack the subscriber stream. Store tokens in `~/.bifrost/publisher.toml` (`0600`) or `BIFROST_PUB_TOKEN`, not in prompts or CLI `--token` args.

## 2. Structured JSON Mode for Agents
Use `--json` on `register` and `pub` for deterministic machine-readable output:

```bash
# Register a queue as JSON
bifrost register --broker https://bifrost.example.com:9443 --json

# Publish async (returns correlation_id)
bifrost pub --profile agent-ops --event build --meta "target=release" --async --json

# Publish sync (--wait returns exit_code, stdout, stderr, timed_out)
bifrost pub --profile agent-ops --event build --meta "target=release" --wait --json
```

## 3. Exit Code Contract
| Exit Code | Meaning |
| :--- | :--- |
| `0` | Handler succeeded |
| `124` | Handler timed out (`timed_out: true`) |
| `126` | Invalid `event_id` / metadata or handler failed to spawn |
| `127` | No allowlisted handler registered for `event_id` |
| Other | Exact exit code returned by the local handler script |

## 4. Handler Hygiene for AI Workflows
- Always quote `"$METADATA"` in bash handlers (`METADATA=$(cat)`).
- Validate or parse structured fields (e.g., `jq` or key=value) before passing them to downstream tools.
- Never pass raw `stdin` metadata to `eval` or `sh -c`.
