// Package enginedouble is a socket-level double of the vLLM v0.32.0 engine and
// of the two programs the allocation agent starts around it, Apptainer and ssh.
// It is test support: only other packages' _test.go files import it, and no
// non-test code may (a test in this package reads the module's sources and
// fails if one does). It imports only the standard library and package
// agentapi, because the agent's tests link it into their own binary.
//
// # The engine
//
// Handler serves the HTTP subset the agent reads: /health, /version,
// /v1/models, /tokenize, /v1/chat/completions and /v1/completions (each
// streamed and not) and /metrics. Each behaviour follows the vLLM v0.32.0
// source named in the comment of the code that implements it. Where the double
// is deliberately simpler than vLLM, this documentation says so.
//
// The tokenizer is deterministic. A token is a whitespace-separated word, and
// its id is the FNV-1a 32-bit hash of the word, modulo 100000, plus 1. The
// chat template renders each message as "<|role|> " + content + " <|assistant|>"
// and, with add_generation_prompt, appends a fixed generation prompt of
// TemplateOverhead-2 words. So one empty user message costs exactly
// TemplateOverhead tokens, and a one-message conversation costs
// TemplateOverhead + the content's words. Generated tokens come from a fixed
// vocabulary of single-word tokens with distinct ids.
//
// Generation follows the prompt's token ids. A greedy request (temperature 0
// or absent) gives the same output every time, as a walk over the vocabulary
// whose odd step varies from token to token: no output repeats one token
// next to itself, and no output is periodic. A sampled request (temperature
// above 0) with a seed gives the same output every time too, a function of the
// prompt and the seed: the double stands for vLLM's seeded sampling in the
// case where it is reproducible (a batch-invariant engine), not for the known
// limit that a seed does not guarantee reproducibility online. The
// greedy-repeat and greedy-diverge modes act on these requests as on greedy
// ones. A sampled request without a seed seeds the walk at random. With min_tokens at or above max_tokens, an output has exactly
// max_tokens tokens and finish reason "length". Otherwise it stops naturally
// after max(NaturalLen, min_tokens) tokens, or at max_tokens if that comes
// first. ignore_eos does not change that: vLLM merges the server's default
// stop-token ids into every request, so only min_tokens guarantees a length
// (the early-stop mode sets NaturalLen). min_tokens above max_tokens is a 400,
// as in vLLM (sampling_params.py:694-701), and the max_tokens it is compared to
// is the clamped one (below). The double does not simulate
// preemption or a prefill phase: a request waits TokenDelay before each token, so
// vllm:num_preemptions_total stays 0 and the time-per-output-token histogram
// observes, for each finished request, TokenDelay if it generated more than one
// token and 0 otherwise (the mean vLLM computes, exactly, not measured).
//
// # Length
//
// Both generation endpoints handle length as vLLM v0.32.0 does, in its order,
// each rule quoted at the code that implements it (maxTokensOf, overWindow).
// A limit over the whole context window is a 400 first, before the prompt is
// read: "max_tokens=N cannot be greater than max_model_len=M. Please request
// fewer output tokens." (renderers/params.py:256-268), where a chat request
// that sets max_completion_tokens is named by it, which also wins over
// max_tokens. A prompt over the context is a 400 whose message says "at least
// M+1 input tokens", never the prompt's own count (params.py:515-535, with the
// tokenizer stopped at M+1, :351-376). A limit that fits the window but not the
// rest of the context is clamped to the rest, not refused: min(M - prompt,
// limit), or the rest with no limit (api_utils.py:196-205). A result under 1,
// which a prompt of exactly M tokens gives, is a 400, "max_tokens must be at
// least 1, got N." with the clamped N (sampling_params.py:688-693). min_tokens
// is checked against the clamped limit. The double does not model the
// character-count pre-check of a very long text (params.py:378-404), which
// depends on the real tokenizer, and it assumes a model with no generation
// config (no default or override of max_tokens).
//
// # Completions
//
// POST /v1/completions takes a prompt in the four forms vLLM takes: a string,
// a list of token IDs, and a batch, a list of strings or of token-ID lists,
// which the double answers as its first prompt in one choice (any other form
// is a 400, and so is a prompt of no tokens, as in vLLM), max_tokens, which is 16
// when the request does not name it and 16 when it is null too, since vLLM
// rewrites a null to the field's default (completion/protocol.py:63 and the
// validator normalize_null_max_tokens, :430-436; a chat request's null is the
// rest of the context), stream, stream_options.include_usage,
// return_token_ids, and the sampling fields of the chat path (temperature,
// min_tokens, ignore_eos, seed, and top_p, top_k, min_p and the three
// penalties, which are recorded and not sampled with). The key guard, the
// model name check, the token counting and the generation rules above are the
// chat path's, a seeded sampled request's repeatable output included, except
// that a prompt has no template: prompt_tokens is the prompt's word count (its token IDs' count for token IDs),
// with no TemplateOverhead. The reply is vLLM's CompletionResponse: object "text_completion",
// choices[0].text (the tokens' words joined by a space), finish_reason,
// stop_reason (null) and usage. A stream is vLLM's completion_stream_generator:
// no role chunk, one chunk per token with that token's text, finish_reason on
// the last token's chunk, a usage chunk with no choices when include_usage is
// set, then data: [DONE].
//
// Every mode that acts on a request acts on a completions request the same way
// (the token delay, slow-first and never-settle, stall, errors-only, kv-low,
// early-stop, loop-above, the greedy modes, reports-nothing for the
// fingerprint), and the counters in /metrics count it: the slow-first and
// never-settle shapes and the greedy-repeat counts are shared with chat, since
// they belong to the engine. Two groups of modes act differently, because they
// are about chat by design. The tool modes (tool-malformed, tool-args-null,
// tool-args-badtype, no-tool-call) change nothing, as a completions request
// has no tools. The reasoning modes (reasoning-first, reasoning-forever) make
// the model reason for the same number of tokens, with the same finish reason
// and usage, but this endpoint has no reasoning parser, so the reasoning tokens
// are part of choices[0].text (and of the stream's text deltas) rather than a
// separate field.
//
// # What reached the engine
//
// Each chat or completions request is recorded when it ends, as a
// LogEvent (the "request" line of HB_ENGINE_DOUBLE_LOG, or the callback of
// HandlerRecording), with the sampling parameters it carried (RequestSampling:
// temperature, top_p, top_k, min_p, the three penalties and seed, each nil
// when the request left it out) and the last 120 bytes of its prompt text
// (Tail): a chat request's last user message, a completions request's
// prompt. A request the double refuses (the errors-only mode, a 4xx)
// is recorded too, with the Outcome "refused", so a test counts the attempts
// a check made. A body that does not decode is not recorded. A request is
// also recorded as "admitted" the moment it has a slot, with its Tail, so a
// request the engine dies under (die-on) is still seen to have begun.
//
// # Reasoning and tool calls
//
// A model that reasons (reasoning-first=<n>, reasoning-forever) says n
// reasoning tokens before its answer, or reasons until max_tokens runs out
// with no answer and the finish reason "length". The reasoning is
// message.reasoning, and delta.reasoning in a stream, as vLLM v0.32.0 names
// them (chat_completion/protocol.py:69-79, generate/base/protocol.py:356-360);
// usage.completion_tokens counts the reasoning tokens. The completion is one
// walk over the vocabulary whose first tokens are the reasoning, so a greedy
// request's token ids start the same with or without the modes.
//
// The model calls a tool only when the last user message names it, or when
// tool_choice forces a call ("required", or a named function): offered tools
// and a prompt that does not mention them get text. The tool-malformed,
// tool-args-null and tool-args-badtype modes make the call's arguments invalid
// JSON, the JSON null, and {"city": 42}; no-tool-call answers with text.
//
// A tool call is streamed in vLLM's delta form: a delta with the call's index,
// id, type and function name, then one delta per token of the arguments with
// the index and "arguments" only, the finish reason "tool_calls" on the last
// chunk. A call that max_tokens cuts off carries part of its arguments and the
// finish reason "length".
//
// # Modes
//
// ParseModes reads the comma-separated value of the environment variable
// HB_ENGINE_DOUBLE, for example "kv-low,slow-first=200ms". The modes are kv-low,
// kv-tokens=<n> (the KV capacity, in tokens, that the engine reports),
// greedy-diverge=<n>, greedy-repeat, early-stop=<n>, loop-above=<tokens>,
// tool-malformed, tool-args-null, tool-args-badtype, no-tool-call,
// reports-nothing, report-max-model-len=<n>, health-fail, health-fail-after=<dur>,
// errors-only, early-headers (a streamed reply's status and headers go out when the request is
// admitted, before the wait for its first token, as vLLM does), die-on=<text> and fail-on=<text>
// (a chat or completions request whose prompt tail
// carries the text, once admitted and recorded, ends the engine process at once with no reply byte,
// or is answered 500: the faults of spike S18, #528), slow-first=<dur>, never-settle=<pct>, stall,
// token-delay=<dur>,
// reasoning-first=<n>, reasoning-forever, reply-bytes=<n> (a non-streamed chat
// reply's content padded to n bytes), and five that leave lines out of
// /metrics: no-prefix-cache-metrics (not the same as prefix caching off, which
// a real vLLM reports as two counters at 0), no-tpot, no-tpot-sum,
// no-tpot-count and no-cache-config-info (vllm:cache_config_info alone, where
// reports-nothing drops it with other things too);
// the startup modes, used by Main only, are start-delay=<dur>,
// exit-after=<dur>[:code], ignore-term, write-caches (writeCaches: one file in
// each cache a real engine fills at start, each at its variable) and
// write-home (one file under HOME, as a cache that ignores its variable
// writes) and print-key (the API key on stderr, which the engine's log then
// holds, as an engine that logs its arguments does); hold-request-log=<file>
// holds back every "request" line of the engine's log, without holding the
// reply, until <file> exists (Config.HoldRequestLog).
//
// # The executables
//
// A test binary becomes the fake programs by calling Dispatch first thing in
// TestMain. Install(dir) makes dir/apptainer and dir/ssh symlinks to the
// running test binary; Dispatch reads filepath.Base(os.Args[0]) and the
// environment variable HB_TEST_ROLE ("engine" for Main, "engine-child" for
// the second process of the ignore-term mode) to decide which program it is.
//
// ApptainerMain handles pull, build --sandbox and exec. Its exec runs the
// image's "vllm" command as the engine double (Main) in a separate process,
// after rewriting each container path that a bind covers to the host path, in
// the arguments and in the values of the variables it carries in. Like
// Apptainer it sets HOME to the caller's home directory and binds it; with
// --no-home nothing is bound, so the engine gets a HOME no one can write, and
// a cache that ignores its variable fails to write; with --home src[:dst] the
// container's HOME is dst, src is bound there (and must exist), and the engine
// on the host gets src. It honours --cleanenv and the APPTAINERENV_ and SINGULARITYENV_ prefixes, so
// under --cleanenv the engine's HB_ENGINE_DOUBLE and HB_ENGINE_DOUBLE_LOG
// reach it only as APPTAINERENV_HB_ENGINE_DOUBLE and
// APPTAINERENV_HB_ENGINE_DOUBLE_LOG. After the rewrite, /v1/models reports the
// host checkpoint path as root, where vLLM would report /hpcburst/model.
// Variables of HB_FAKE_APPTAINER_LOG, HB_FAKE_SSH_LOG and HB_ENGINE_DOUBLE_LOG
// name files that record each invocation as one JSON line; a variable whose
// name ends in KEY or TOKEN is recorded as its sha256, never in clear.
//
// SSHMain validates the options a dial-home forward must carry and forwards a
// local Unix socket to a TCP address, as ssh -N -L does.
package enginedouble
