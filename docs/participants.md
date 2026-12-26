# Participants and the human inbox

A workflow maps each participant ID to an adapter specification. A local adapter receives a dictionary of input-port values and a stable call ID. A successful result is a dictionary keyed by output port. The coordinator validates and persists that result before forwarding it. Use a dedicated, trusted workflow for local programs and service endpoints.

## Discrete GNN model step

Use `{"kind":"gnn","model":RECORD,"observation_port":"observation","prior_port":"prior","action_port":"action","output_port":"belief"}`. Replace `RECORD` with a GNN v6 `gnn-model-record/v1` object or its JSON file path relative to the workflow. The workflow loader snapshots external model records. The optional `source_sha256` value takes the full `sha256:…` digest from the upstream record. Reproduce the record using the pinned GNN interpreter:

```sh
python -m gnn.model_record model.gnn.md --compact > model.record.json
```

This adapter implements filtering for one finite state factor and observation modality in extraction schema 1.0.0. Its input ports have distinct roles.

| Input | Effect |
| --- | --- |
| Prior vector | Uses the supplied normalized vector, or the model's D prior when omitted. |
| Integer action | Predicts a new prior with the model's action-conditioned B matrix. Requires a consistent stored or declared axis order. |
| Integer observation | Multiplies the predicted prior by the corresponding row of A and normalizes the posterior. |

Indices are zero-based. Each A column and each B next-state slice must be a probability distribution. Zero evidence is a reported model failure. A prior-only step passes the belief forward. For other families, use an executable or service adapter with a qualified numerical backend. The acceptance examples include two source-bound upstream records that can be regenerated from their Markdown files.

### Rare observations

The input sum tolerance of `1e-8` applies to the total mass only. Every
coordinate must be between zero and one, including transitions for actions
that were not selected.

For example, let the prior be `[0.4, 0.6]` and let a rare observation have
the same positive likelihood in both states. Its posterior must retain the
same odds. At the smallest positive binary64 likelihood, multiplying each
prior weight by the likelihood in floating point can produce zero in one
coordinate and a positive weight in the other.

The participant keeps its usual floating-point calculation for ordinary
products. When a positive product enters the subnormal range or rounds to
zero, it recomputes affected transition rows or the conditioning step with
exact ratios of the supplied binary values. If an action and observation
arrive together, the transition keeps this precision through conditioning.
A genuinely impossible observation still fails.

Returned beliefs use binary64. A prediction sent as a separate message can
therefore lose probabilities smaller than the representable range. Supply
the action and observation in the same call when that distinction matters.
A probability already parsed as zero cannot be recovered.

## Local programs and model services

| Kind | Configuration | Wire format |
| --- | --- | --- |
| `exec` | A trusted `argv` list with the executable first. Configure its environment outside the workflow. | JSON `{"call_id":"…","inputs":{…}}` on standard input, one output-port object on standard output. |
| `http` | Full endpoint URL and the environment name in `token_env`. | POST the same call object and accept an output-port object. |
| `ollama` | A model name and the full Ollama `/api/chat` endpoint. | Non-streaming chat request, returns `message.content`. |
| `openai` | A model name, full OpenAI-compatible `/v1/chat/completions` endpoint, and credential environment name. | Non-streaming chat request, returns the first choice's message content. |

For LLM adapters the input port defaults to `prompt` and the output port to `text`. Override these with `input_port` and `output_port`. Non-string prompt values are serialized as JSON. For example, a local model specification can be written as `{"kind":"ollama","url":"http://127.0.0.1:11434/api/chat","model":"local-model","input_port":"belief","output_port":"summary"}`. The tests exercise the real client protocols against loopback fixtures. Live provider availability and model behavior depend on the configured deployment.

Network calls use HTTPS, with HTTP also available for loopback endpoints. A remote HTTP or OpenAI-compatible endpoint requires a bearer credential through `token_env`. URL credentials and redirects are refused. Every request includes `Idempotency-Key`; providers must document their own acceptance of that key before retries are enabled for an external effect. The adapters bound requests and responses to one MiB, and support `timeout` in seconds with a default of 30 and a maximum of 300. A timed-out call or unusable response after dispatch enters reconciliation. The `exec` adapter invokes its argument list directly and gives the process only PATH and locale settings. Use a dedicated wrapper for a program requiring additional deployment configuration.

## Review tasks in the browser

1. Set `GNN_HUMAN_TOKEN` in the coordinator environment using your local secret manager. This binds the principal `human`. Set a distinct `GNN_WORKER_TOKEN` for the principal `worker`.
2. Run `gnn-orchestrate --db runs.sqlite serve --host 127.0.0.1 --port 8080` and open `http://127.0.0.1:8080/inbox`. Put a TLS reverse proxy in front of the service for remote participants.
3. Enter the human access token, review the question and input evidence, and submit the named outputs as JSON or reject with a reason. The browser holds the token in tab memory. Locking or reloading the page clears it.
4. Configure named reviewers and workers via `GNN_INBOX_BINDINGS`. It holds a JSON list such as `[{"role":"human","actor":"reviewer","token_env":"REVIEWER_TOKEN"}]`. Use `assigned_to:"reviewer"` in the corresponding participant specification. Each actor needs a distinct secret value. A task without an assignee can be claimed by an authenticated actor in its role.

Include `question` and `consequence` in a human participant specification to explain the decision. The coordinator derives the expected response from the declared output ports. Supply `response_schema` to customize the hint shown to reviewers. Output ports and their schemas in the topology determine accepted output types. The CLI operates on the coordinator's local database, so its deployment account needs exclusive filesystem control over that database.

## Polling workers and human API

Send an Authorization bearer header on every API request. Substitute `human` or `worker` for `ROLE`.

| Method and path | Request or response |
| --- | --- |
| `GET /api/ROLE/tasks` | Returns `{"tasks":[…]}` with scoped task IDs, input evidence, and status. |
| `POST /api/ROLE/tasks/ID/claim` | Send `{}` or `{"lease_seconds":120}` to claim the task for a bounded interval. |
| `POST /api/ROLE/tasks/ID/respond` | Send `{"outputs":{"decision":"go"}}` while the actor holds the lease. |
| `POST /api/ROLE/tasks/ID/reject` | Send `{"reason":"…"}` while the actor holds the lease. |

POST requests take an application/json body. A scoped worker task may supply an `operation` label. Claims enforce role and assignee. A second actor racing the winner receives a conflict. `lease_seconds` may be any integer from 1 through 86400 inclusive; it defaults to 60. Out-of-range or non-integer values are rejected. Successful submissions return the accepted task ID. To recover an interrupted submission, retry the identical response under the same actor. The coordinator deduplicates an identical completed decision.

## Attributing evidence to individual outputs

By default every output inherits all of its call's input deliveries and evidence IDs. A participant whose outputs depend on distinct inputs can declare `"output_lineage": {"estimate_a": ["reading_a"], "estimate_b": ["reading_b"]}` in its adapter definition. Each list names distinct declared inputs. The call must actually receive those inputs before it can emit the corresponding output. Outputs omitted from the map keep all-input ancestry. This declaration is a scientific claim about the adapter's implementation and should be reviewed alongside its code. An output using both readings must retain both ancestries.

A GNN adapter can also supply its record without a topology model binding. The coordinator validates that exact standalone record through the configured router at admission and again immediately before inference, including when resuming an older database. This preserves record-only workflows while applying the router's current reader profiles. A source-bound belief export still requires the original source bytes and their matching topology record.
