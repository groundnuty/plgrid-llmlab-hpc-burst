package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// CheckpointSpec names the checkpoint to serve. Its per-file SHA-256 list is
// computed by the controller and kept in the identity record.
type CheckpointSpec struct {
	// Repository is the checkpoint's repository, for example on the Hugging
	// Face Hub.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Repository string `json:"repository"`

	// Revision is the checkpoint's full commit ID: 40 lowercase hex
	// characters. A branch, a tag or an abbreviated ID is refused, because a
	// mutable reference cannot be hashed meaningfully (HBEP-3, HBEP-9).
	//
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:XValidation:rule="self.matches('^[0-9a-f]{40}$')",message="revision must be a full commit id: 40 lowercase hex characters; a branch name, a tag or an abbreviated id is refused"
	Revision string `json:"revision"`

	// HubTokenRef refers to the token for a gated repository. It is referenced
	// like provider credentials and is never a deployment-ID input.
	//
	// +optional
	HubTokenRef *CredentialsReference `json:"hubTokenRef,omitempty"`
}

// EngineSpec names the engine and its image.
type EngineSpec struct {
	// Name of the engine, for example "vllm".
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`

	// Version of the engine.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Version string `json:"version"`

	// ImageDigest is the engine image's digest: "sha256:" and 64 lowercase hex
	// characters (HBEP-3, the v1 canonical object). The JSON key is camelCase
	// like every field of the API; the hash object's key, image_digest, stays
	// snake_case, and pkg/deploymentid maps this field onto it.
	//
	// +kubebuilder:validation:MaxLength=71
	// +kubebuilder:validation:XValidation:rule="self.matches('^sha256:[0-9a-f]{64}$')",message="imageDigest must be 'sha256:' followed by 64 lowercase hex characters"
	ImageDigest string `json:"imageDigest"`

	// Image is the engine image's repository, without a tag or digest, for
	// example "docker.io/vllm/vllm-openai". The allocation agent pulls
	// Image@ImageDigest (HBEP-7, The allocation agent: an Instance's launch
	// holds the image reference and its digest). It is not a deployment-ID
	// input: the digest names the bytes, and pkg/deploymentid hashes only it.
	// The schema requires ImageDigest beside it, so every launch pulls
	// Image@ImageDigest (`@hpc-burst-science-agent`, 31 Oct 2026).
	//
	// The repository names no tag: the text after its last "/" holds no ":"
	// (a ":" before it is a registry port, as in registry.example:5000/vllm).
	// A tag is refused rather than ignored, because the agent pulls by digest
	// and a tag beside it would mislead a reader.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^[a-z0-9][a-z0-9._:/-]*[a-z0-9]$`
	// +kubebuilder:validation:XValidation:rule="!self.substring(self.lastIndexOf('/') + 1).contains(':')",message="image is a repository without a tag: the agent pulls image@imageDigest, so write docker.io/vllm/vllm-openai, not docker.io/vllm/vllm-openai:latest"
	Image string `json:"image"`
}

// EngineFlag is one engine flag. The spec lists flags as ordered pairs, so no
// command line is parsed (HBEP-3, Deployment ID). The name rules keep every key
// of the hashed object ASCII and refuse the other spellings that reach the same
// flag. A name is written with lowercase letters, digits, dashes and
// underscores; every refusal below compares it after replacing "_" with "-",
// because vLLM reads max_num_seqs and max-num-seqs as one flag
// (vllm/utils/argparse_utils.py, v0.32.0, lines 120 and 338-344), so api_key is
// refused as api-key is. HBEP-3 and the deployment-ID library normalise the
// same way.
//
//   - vLLM's parsers never set allow_abbrev, so Python's argparse expands a
//     unique prefix: "--api-ke SECRET" is "--api-key SECRET". Every proper
//     prefix of a known long name is refused. The known names are the flags of
//     HBEP-3's v1 table, with the refused, framework-passed and boolean ones;
//     a flag outside that list is an input of unknown name, and its prefixes
//     are not checked here (the deployment-ID library has the engine's full
//     list). A name that is itself a known flag stays admitted even when it is
//     the prefix of another (tokenizer, tokenizer-mode), because argparse takes
//     an exact match first.
//   - Short aliases (tp, pp, dp and the others vLLM v0.32.0 defines) and dotted
//     sub-keys (X.k, which the parser folds into a JSON value) are refused.
//   - vLLM's --config replaces itself with every key of a file, so a config
//     flag could carry the flags refused here, and only its path would be
//     hashed. It is refused. So is lora-modules in alpha: it names other
//     checkpoints without a pinned revision.
//   - vLLM generates --no-<name> for each boolean flag (argparse's
//     BooleanOptionalAction, vllm/engine/arg_utils.py, v0.32.0, line 380), but
//     HBEP-3 gives a boolean under its positive name with "true" or "false", so
//     a no- prefix is refused and a boolean's value is checked.
//   - A speculative-config that names a draft model is refused in alpha, and
//     a tokenizer other than the checkpoint's needs a pinned tokenizer-revision
//     (ServingSpec).
//   - max-model-len takes only a plain positive decimal integer (no sign, no
//     leading zero, no suffix such as 32k, no exponent, not auto), because the
//     controller compares it with the value the engine reports and works out
//     the longest context from it (HBEP-3, HBEP-7;
//     `@hpc-burst-science-agent`, 31 Oct 2026). A flag in flags is a typed
//     name and value, not a free-form map, so the rule is on the flag and
//     tests the name after "_" is replaced with "-".
//   - tensor-parallel-size, pipeline-parallel-size and data-parallel-size take
//     only a plain positive decimal integer, by the same pattern: the lifecycle
//     controller multiplies the first two to size an Instance's GPUs and reads
//     the third to refuse a data-parallel size above 1 (HBEP-4, HBEP-7;
//     `@hpc-burst-science-agent`, 31 Oct 2026). Only the forms that are never
//     valid are refused here (0, a negative value, a non-integer, auto, a sign,
//     an exponent, whitespace). A data-parallel-size above 1 is admitted: the
//     controller turns it into SpecUnsupported, so CEL does not.
//
// The alias list is vLLM v0.32.0's. The lists of known names and booleans are
// the table's; a change to the table changes these markers (HBEP-3).
//
// +kubebuilder:validation:XValidation:rule="!self.name.startsWith('-')",message="an engine flag name is a long name without leading dashes: write 'max-model-len', not '--max-model-len', and never a short alias such as '-tp'"
// +kubebuilder:validation:XValidation:rule="self.name.matches('^[a-z0-9][a-z0-9_-]*$')",message="an engine flag name matches ^[a-z0-9][a-z0-9_-]*$: lowercase ASCII letters, digits, hyphens and underscores, starting with a letter or digit, so no uppercase, no '=' and no space"
// +kubebuilder:validation:XValidation:rule="!self.name.contains('.')",message="a dotted sub-key such as hf-overrides.rope is refused: give the JSON value under the long name, hf-overrides"
// +kubebuilder:validation:XValidation:rule="!(self.name.replace('_', '-') in ['ac', 'asc', 'cc', 'dc', 'dcp', 'dp', 'dpa', 'dpb', 'dpe', 'dph', 'dpl', 'dpm', 'dpn', 'dpp', 'dpr', 'ep', 'n', 'pcp', 'pp', 'q', 'r', 'sc', 'tp'])",message="a short flag alias such as tp, pp or dp is refused: write the long flag name, for example tensor-parallel-size"
// +kubebuilder:validation:XValidation:rule="!self.name.replace('_', '-').startsWith('no-')",message="a boolean flag is given under its positive name with the value 'true' or 'false': write enable-prefix-caching with 'false', not no-enable-prefix-caching"
// +kubebuilder:validation:XValidation:rule="!(self.name.replace('_', '-') in ['trust-remote-code', 'enforce-eager', 'enable-expert-parallel', 'enable-auto-tool-choice', 'enable-prefix-caching', 'enable-chunked-prefill', 'enable-log-requests']) || self.value in ['true', 'false']",message="a boolean flag takes exactly 'true' or 'false': write enable-prefix-caching with the value 'true' or 'false', not '1', 'True' or an empty value"
// +kubebuilder:validation:XValidation:rule="!['api-key', 'hf-token'].exists(k, k.startsWith(self.name.replace('_', '-')))",message="a key is never written in a spec: the framework issues each Instance's API key, and a Hub token goes in checkpoint.hubTokenRef (api-key and hf-token are refused, in either spelling, and so is any abbreviation of them, because vLLM expands a unique prefix)"
// +kubebuilder:validation:XValidation:rule="!['model', 'revision', 'chat-template'].exists(k, k.startsWith(self.name.replace('_', '-')))",message="the framework passes model, revision and chat-template itself: set checkpoint and chatTemplate instead (an abbreviation of these names is refused too, because vLLM expands a unique prefix)"
// +kubebuilder:validation:XValidation:rule="!'config'.startsWith(self.name.replace('_', '-'))",message="config is refused: vLLM's --config reads a file that can set any flag, so the flags hashed here would not be the flags that run; write each flag in flags (an abbreviation of config is refused too)"
// +kubebuilder:validation:XValidation:rule="!'lora-modules'.startsWith(self.name.replace('_', '-'))",message="lora-modules is refused in alpha: it names other checkpoints without a pinned revision (a pinned form is for beta); an abbreviation of it is refused too"
// +kubebuilder:validation:XValidation:rule="self.name.replace('_', '-') != 'speculative-config' || !self.value.matches('[\"]model[\"][[:space:]]*:')",message="a speculative-config that names a draft model is refused in alpha: the draft model is another checkpoint without a pinned revision (a pinned form is for beta)"
// +kubebuilder:validation:XValidation:rule="self.name.replace('_', '-') in ['dtype', 'quantization', 'kv-cache-dtype', 'max-model-len', 'tokenizer', 'tokenizer-mode', 'tokenizer-revision', 'trust-remote-code', 'load-format', 'hf-overrides', 'enforce-eager', 'compilation-config', 'attention-backend', 'tensor-parallel-size', 'pipeline-parallel-size', 'enable-expert-parallel', 'speculative-config', 'seed', 'generation-config', 'override-generation-config', 'tool-call-parser', 'enable-auto-tool-choice', 'reasoning-parser', 'chat-template-content-format', 'default-chat-template-kwargs', 'model', 'revision', 'chat-template', 'enable-prefix-caching', 'max-num-seqs', 'max-num-batched-tokens', 'enable-chunked-prefill', 'gpu-memory-utilization', 'kv-cache-memory-bytes', 'cpu-offload-gb', 'host', 'port', 'uds', 'served-model-name', 'download-dir', 'distributed-executor-backend', 'log-level', 'disable-log-stats', 'enable-log-requests', 'api-key', 'hf-token', 'config', 'lora-modules'] || !['dtype', 'quantization', 'kv-cache-dtype', 'max-model-len', 'tokenizer', 'tokenizer-mode', 'tokenizer-revision', 'trust-remote-code', 'load-format', 'hf-overrides', 'enforce-eager', 'compilation-config', 'attention-backend', 'tensor-parallel-size', 'pipeline-parallel-size', 'enable-expert-parallel', 'speculative-config', 'seed', 'generation-config', 'override-generation-config', 'tool-call-parser', 'enable-auto-tool-choice', 'reasoning-parser', 'chat-template-content-format', 'default-chat-template-kwargs', 'model', 'revision', 'chat-template', 'enable-prefix-caching', 'max-num-seqs', 'max-num-batched-tokens', 'enable-chunked-prefill', 'gpu-memory-utilization', 'kv-cache-memory-bytes', 'cpu-offload-gb', 'host', 'port', 'uds', 'served-model-name', 'download-dir', 'distributed-executor-backend', 'log-level', 'disable-log-stats', 'enable-log-requests', 'api-key', 'hf-token', 'config', 'lora-modules'].exists(k, k.startsWith(self.name.replace('_', '-')))",message="a proper prefix of a known flag name is refused: vLLM's parser expands an abbreviation, so two spellings of one flag would give two deployment IDs; write the full long name"
// +kubebuilder:validation:XValidation:rule="self.name.replace('_', '-') != 'max-model-len' || self.value.matches('^[1-9][0-9]*$')",message="max-model-len is a plain positive decimal integer such as 32768: values such as 32k, auto, -1, 0, +5 and 1e4 are refused, because the controller compares the value the engine reports with it and sizes the longest context from it"
// +kubebuilder:validation:XValidation:rule="!(self.name.replace('_', '-') in ['tensor-parallel-size', 'pipeline-parallel-size', 'data-parallel-size']) || self.value.matches('^[1-9][0-9]*$')",message="tensor-parallel-size, pipeline-parallel-size and data-parallel-size are plain positive decimal integers such as 2: values such as 0, -1, +2, 1.5, 1e2, auto and ' 2' are refused, because the controller multiplies the first two to size the GPUs and reads the third to refuse a data-parallel size above 1"
type EngineFlag struct {
	// Name is the flag's long name without its leading dashes.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Name string `json:"name"`

	// Value is the flag's value as the user wrote it. A boolean flag is given
	// under its positive name, with "true" or "false". A value that is JSON
	// stays the string given.
	//
	// +kubebuilder:validation:MaxLength=8192
	Value string `json:"value"`
}

// EnvVar is one environment variable of the engine. Names are POSIX names in
// uppercase ASCII, so every key of the hashed object is ASCII.
//
// +kubebuilder:validation:XValidation:rule="self.name.matches('^[A-Z_][A-Z0-9_]*$')",message="an environment variable name matches ^[A-Z_][A-Z0-9_]*$: uppercase ASCII letters, digits and underscores, not starting with a digit"
// +kubebuilder:validation:XValidation:rule="!(self.name in ['HF_TOKEN', 'HUGGING_FACE_HUB_TOKEN', 'VLLM_API_KEY', 'S3_ACCESS_KEY_ID', 'S3_SECRET_ACCESS_KEY'])",message="a key is never written in a spec: a Hub token goes in checkpoint.hubTokenRef and the framework issues each Instance's API key (HF_TOKEN, HUGGING_FACE_HUB_TOKEN, VLLM_API_KEY, S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY are refused)"
type EnvVar struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	Name string `json:"name"`

	// +kubebuilder:validation:MaxLength=8192
	Value string `json:"value"`
}

// ServingSpec says what is served and how: the checkpoint and its revision,
// the engine and its version, engine flags, the chat template and the
// environment (HBEP-3, Vocabulary). The deployment ID's inputs come from it.
// An edit to it is allowed and rolls out new IDs (HBEP-3, open question 7).
//
// A tokenizer other than the checkpoint's carries the same risk as an unpinned
// checkpoint (L-8.3): it needs a tokenizer-revision flag that is a full commit
// id, or the spec is refused (HBEP-3, References to other checkpoints inside
// input values). A tokenizer-revision must be a full commit id wherever it
// appears, since a branch name is mutable. Flag names compare after replacing
// "_" with "-".
//
// +kubebuilder:validation:XValidation:rule="!has(self.flags) || !self.flags.exists(f, f.name.replace('_', '-') == 'tokenizer' && f.value != self.checkpoint.repository) || self.flags.exists(f, f.name.replace('_', '-') == 'tokenizer-revision' && f.value.matches('^[0-9a-f]{40}$'))",message="a tokenizer other than the checkpoint's needs a tokenizer-revision flag that is a full commit id: 40 lowercase hex characters"
// +kubebuilder:validation:XValidation:rule="!has(self.flags) || self.flags.all(f, f.name.replace('_', '-') != 'tokenizer-revision' || f.value.matches('^[0-9a-f]{40}$'))",message="tokenizer-revision must be a full commit id: 40 lowercase hex characters; a branch name or a tag is mutable"
type ServingSpec struct {
	Checkpoint CheckpointSpec `json:"checkpoint"`
	Engine     EngineSpec     `json:"engine"`

	// Flags are the engine flags, in order. A flag given more than once is
	// listed more than once.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=128
	Flags []EngineFlag `json:"flags,omitempty"`

	// Env lists the engine's environment variables.
	//
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	Env []EnvVar `json:"env,omitempty"`

	// ChatTemplate is the text of one chat template, when the spec gives one.
	// It is a pointer: an omitted template (the checkpoint's own applies,
	// HBEP-3) and an explicitly empty one are different specs that can give
	// different deployment IDs. A checkpoint's own list of named templates is
	// not given here: the deployment-ID library refuses one that has no entry
	// named default and tells the operator to name the template in the spec.
	//
	// +optional
	// +kubebuilder:validation:MaxLength=262144
	ChatTemplate *string `json:"chatTemplate,omitempty"`
}

// ManagedCatalogEntry is a model a managed platform serves from its catalog
// (HBEP-3, open question 2). The platform decides what runs, so the entry has
// no checkpoint, engine, flags or template: everything else is opaque, and the
// deployment ID is over the platform, the catalog name and any revision the
// platform reports.
type ManagedCatalogEntry struct {
	// Platform is the managed platform that serves the entry.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Platform string `json:"platform"`

	// CatalogName is the name of the entry in the platform's catalog.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	CatalogName string `json:"catalogName"`

	// Revision is the revision the platform reports for the entry. It is
	// omitted when the platform reports none; an empty revision is not the
	// same.
	//
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	Revision *string `json:"revision,omitempty"`
}

// ModelSource says what a ModelDeployment serves. Exactly one of Served (a
// checkpoint run on an engine of ours, on a batch platform) and Managed (a
// catalog entry of a managed platform) is set, so a managed entry carries no
// checkpoint, engine digest or flags that do not exist for it.
//
// +kubebuilder:validation:XValidation:rule="has(self.served) != has(self.managed)",message="source names exactly one of served and managed"
type ModelSource struct {
	// Served is a checkpoint served by an engine we run. It may change while
	// the deployment serves.
	//
	// +optional
	Served *ServingSpec `json:"served,omitempty"`

	// Managed is a catalog entry of a managed platform.
	//
	// +optional
	Managed *ManagedCatalogEntry `json:"managed,omitempty"`
}

// ProviderSelection says which providers a deployment may use: providers by
// name, by label selector, or both.
//
// +kubebuilder:validation:XValidation:rule="(has(self.names) && size(self.names) > 0) || has(self.selector)",message="name at least one provider, or give a label selector"
type ProviderSelection struct {
	// Names lists Providers by name, each once. The order is meaningful:
	// a new primary goes to the first listed Provider that is Ready and batch,
	// and a replacement that cannot stay on its predecessor's Provider to the
	// next one in order (HBEP-7, Where). Providers that only the selector
	// matches come after the listed ones, in name order (a contracts
	// decision). The list is atomic, not a set, so its order is part of the
	// value and no merge reorders it; a CEL rule refuses a repeated name.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:XValidation:rule="self.all(n, self.exists_one(m, m == n))",message="providers.names lists each Provider once: its order is the order the Providers are tried in (HBEP-7, Where)"
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Names []string `json:"names,omitempty"`

	// Selector selects Providers by their labels, for example every provider
	// on one platform.
	//
	// +optional
	Selector *metav1.LabelSelector `json:"selector,omitempty"`
}

// ModelDeploymentSpec is what to serve: model, serving spec, number of
// instances, where, until when, and the default retention policy. HBEP-7 adds
// the lease limit and the workload.
//
// +kubebuilder:validation:XValidation:rule="!has(self.source.served) || has(self.workload)",message="a served deployment needs a workload: its shapes drive warm-up and qualification (HBEP-7); contextTokens.typical, outputTokens.typical and targetSessions are required"
// +kubebuilder:validation:XValidation:rule="!has(self.servingWindow) || self.instances <= 1",message="a deployment with servingWindow has instances 0 or 1: one Instance, and no second at any time (HBEP-7, The one-off serving window)"
// +kubebuilder:validation:XValidation:rule="!has(self.servingWindow) || has(self.source.served)",message="servingWindow is for a served source only: a managed catalog entry submits no job"
// +kubebuilder:validation:XValidation:rule="has(oldSelf.servingWindow) == has(self.servingWindow)",message="servingWindow can't be added to or removed from an existing deployment: create a new ModelDeployment"
//
// A deployment with spec.share keeps to phase 1 of HBEP-259 (Phase 1, The declaration, Validation at admission;
// amended 2026-12-29). Each rule below is a no-op without a share. The schema defaults of overAllocation (1) and
// hedgeWidth (2) are applied before CEL, so a spec with a share that leaves either out is refused, never silently
// hedged or over-allocated. A share's presence is fixed at creation, as servingWindow's is; its values may change.
// A deployment with a share sets no CUDA_VISIBLE_DEVICES in its engine's env: the agent names the engine's device and
// replaces any such value, the second line of defence (amended 2026-12-30).
//
// +kubebuilder:validation:XValidation:rule="!has(self.share) || has(self.source.served)",message="spec.share is for a served source only: a managed catalog entry runs no engine of ours to cap (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || (has(self.resources) && has(self.resources.cpusPerGpu) && has(self.resources.memPerGpu))",message="a deployment with spec.share sets spec.resources with both cpusPerGpu and memPerGpu: what its Instance needs inside the shared job (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || !has(self.source.served) || !has(self.source.served.flags) || !self.source.served.flags.exists(f, f.name.replace('_', '-') in ['gpu-memory-utilization', 'kv-cache-memory-bytes'])",message="a deployment with spec.share sets neither gpu-memory-utilization nor kv-cache-memory-bytes in its flags: the framework caps its engine at its share (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || !has(self.source.served) || !has(self.source.served.flags) || self.source.served.flags.all(f, !(f.name.replace('_', '-') in ['tensor-parallel-size', 'pipeline-parallel-size']) || f.value == '1')",message="a deployment with spec.share has one GPU per Instance: tensor-parallel-size and pipeline-parallel-size are absent or 1 (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || !has(self.workersPerInstance) || self.workersPerInstance == 1",message="a deployment with spec.share has workersPerInstance 1 (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || self.instances <= 1",message="a deployment with spec.share has instances 0 or 1 (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || (has(self.overAllocation) && self.overAllocation == 0)",message="a deployment with spec.share writes overAllocation: 0; its schema default, 1, applies before this check, so leaving it out is refused (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || (has(self.hedgeWidth) && self.hedgeWidth == 1)",message="a deployment with spec.share writes hedgeWidth: 1; its schema default, 2, applies before this check, so leaving it out is refused (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || !has(self.servingWindow)",message="a deployment with spec.share sets no servingWindow (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || !has(self.retentionPolicy) || !has(self.retentionPolicy.releaseWhenUnusable) || !self.retentionPolicy.releaseWhenUnusable",message="a deployment with spec.share sets no retentionPolicy.releaseWhenUnusable (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="has(oldSelf.share) == has(self.share)",message="spec.share can't be added to or removed from an existing deployment: create a new ModelDeployment, since an edit must not be able to cause an outage at the next drain (HBEP-259, phase 1)"
// +kubebuilder:validation:XValidation:rule="!has(self.share) || !has(self.source.served) || !has(self.source.served.env) || !self.source.served.env.exists(e, e.name == 'CUDA_VISIBLE_DEVICES')",message="a deployment with spec.share sets no CUDA_VISIBLE_DEVICES in source.served.env: the framework names the device its engine sees (HBEP-259, phase 1)"
type ModelDeploymentSpec struct {
	// Model is the model name clients send. Names follow LLMLab's.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:XValidation:rule="!self.contains('#')",message="a model name never contains '#': a request's model name splits a Workload off at its only '#' (HBEP-3, Grammar)"
	Model string `json:"model"`

	// Source says what is served: a checkpoint on our engine, or a catalog
	// entry of a managed platform. Exactly one.
	Source ModelSource `json:"source"`

	// Instances is the number of Instances wanted. It is the scale
	// subresource's replica count.
	//
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	Instances int32 `json:"instances"`

	// WorkersPerInstance is the number of workers in each Instance (beta; HBEP-7,
	// Several workers): copies of the Instance's engine launch, each using
	// tensor-parallel-size times pipeline-parallel-size GPUs of the Instance's one
	// node, behind the Instance's router. Absent is 1, alpha's one worker. The
	// controller copies it into each Instance's launch.workers, when it is above 1,
	// as it creates the Instance, so an Instance of one worker stays as it was
	// before workers were counted, and a change applies only to Instances created
	// after it, a replacement at handover or a scale-up, and running Instances keep
	// their count. It is capacity, not a deployment-ID input (HBEP-3), like
	// instances. The Allocation's GPU count is this times tensor-parallel-size
	// times pipeline-parallel-size, refused on a Provider, never capped, above the
	// partition's gpusPerNode or the QOS's maxGpusPerUser (HBEP-7, Provisioning).
	// Above 1 it needs the lifecycle controller's --instance-router envoy, since
	// several workers always run behind a router; without it the deployment is
	// refused, with Degraded reason SpecUnsupported (HBEP-7, Several workers).
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=8
	WorkersPerInstance *int32 `json:"workersPerInstance,omitempty"`

	// HedgeWidth is the most Providers one hedge spans at once (beta; HBEP-7,
	// What the controller reads, and Hedging (beta)). A hedge is the
	// Allocations submitted for one missing primary or one replacement, at most
	// one per Provider. Absent is 2, the API server's default
	// (HedgeWidthCount); with 1 nothing is hedged. A lower value applies to
	// members added after it and cancels none, so lowering it releases
	// nothing. It is capacity, not a deployment-ID input (HBEP-3), like
	// instances.
	//
	// +optional
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=8
	HedgeWidth *int32 `json:"hedgeWidth,omitempty"`

	// OverAllocation is k, the extra Allocations per Provider (beta; HBEP-7,
	// What the controller reads, and Over-allocation and qualification (beta),
	// k): one extra is created on each Provider where a pass creates new
	// Allocations for missing primaries, its Instance qualified and ranked
	// against that Provider's primaries, and the lowest ranked kept as warm
	// capacity. Absent is 1, the API server's default (OverAllocationCount;
	// owner, 29 Oct and 15 Nov 2026); 0 turns over-allocation off. Beta admits
	// 0 and 1 only, since no rule adjusts k yet. It is capacity, not a
	// deployment-ID input (HBEP-3), like instances.
	//
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	OverAllocation *int32 `json:"overAllocation,omitempty"`

	// Providers says where the deployment may run.
	Providers ProviderSelection `json:"providers"`

	// EndTime is when the deployment ends: its Instances drain and end without
	// replacement.
	//
	// +optional
	EndTime *metav1.Time `json:"endTime,omitempty"`

	// RetentionPolicy is the default retention policy of the Allocations that
	// host this deployment's Instances. When it is absent, the default is to
	// keep until the deployment's end time (HBEP-7, open question 13).
	//
	// +optional
	RetentionPolicy *RetentionPolicy `json:"retentionPolicy,omitempty"`

	// Resources lowers the CPUs and memory per GPU the deployment's Allocations
	// request, below its Provider's partition (beta; HBEP-4, open question 11;
	// HBEP-7, Provisioning; #834). Each value set must be at most the
	// partition's: a Provider whose partition gives less is refused for the
	// deployment's new Allocations, and with no allowed Provider that fits the
	// deployment is Degraded with SpecUnsupported. A value left out takes the
	// partition's.
	//
	// +optional
	Resources *HostShare `json:"resources,omitempty"`

	// Share is the deployment's share of its Instance's GPU (beta; HBEP-259, phase 1, The declaration): the GPU memory
	// it needs per GPU, and the ModelDeployments it shares an Allocation with. Absent, the deployment runs on whole
	// GPUs, exactly as before. A deployment with a share sets resources with both values, no cap flag
	// (gpu-memory-utilization or kv-cache-memory-bytes), one GPU per Instance, workersPerInstance 1, instances 0 or 1,
	// overAllocation 0 and hedgeWidth 1 written, no servingWindow and no releaseWhenUnusable, on a served source. Its
	// presence is fixed at creation: an update can't add or remove it, only change its values. Deployments that name
	// each other in their with lists share one Allocation, each engine capped at its share; the lifecycle controller refuses a
	// share that doesn't fit its partition's gpuMemory, with Degraded reason SpecUnsupported. It is not a
	// deployment-ID input.
	//
	// +optional
	Share *GPUShare `json:"share,omitempty"`

	// LeaseLimit is the longest time limit of the deployment's Allocations,
	// when it is shorter than the partition's maxTime (HBEP-7, What the
	// controller reads; HBEP-4, open question 11). A short lease makes a real
	// handover testable in hours.
	//
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="leaseLimit must be a positive duration that fits Go's time.Duration (above 0s, at most 2562047h)"
	LeaseLimit *Duration `json:"leaseLimit,omitempty"`

	// ServingWindow is a one-off serving window (beta; HBEP-7, The one-off serving window): the deployment serves one
	// Instance for this long from the first time an Instance of it is ready, with no second Instance at any time (no
	// replacement, hedge member, extra or reserved replacement slot, whatever hedgeWidth and overAllocation say;
	// status.servingWindow.ignored lists them), and then ends for good: its end is recorded in status.ended with reason
	// ServingWindow, which no edit reopens. The window can't outlast the serving Allocation's drain start
	// (status.servingWindow.latestEnd); spec.endTime, when earlier, ends it first. At least one minute; presence fixed at
	// creation; instances 0 or 1; served sources only. It is not a deployment-ID input.
	//
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m')",message="servingWindow must be a duration of at least one minute"
	ServingWindow *Duration `json:"servingWindow,omitempty"`

	// Workload holds the shapes for warm-up and qualification (HBEP-7, What
	// the controller reads). A served deployment needs one.
	//
	// +optional
	Workload *DeploymentWorkload `json:"workload,omitempty"`

	// Workloads names the Workloads in this ModelDeployment's namespace that it
	// serves; empty serves every Workload of its model (HBEP-7; HBEP-5, Workloads).
	// A name that is no Workload of its model in this namespace serves nothing and
	// sets no condition, a stated limit. It is a routing input only: warm-up and
	// qualification keep spec.workload, so an edit releases nothing, and the capacity
	// guard accepts an agent's edit of it (HBEP-11). Each name once; a CEL rule refuses a
	// repeated name. The list is atomic (`@hpc-burst-science-agent`, 18 Nov 2026, #764 Q2).
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:XValidation:rule="self.all(x, self.exists_one(y, y == x))",message="spec.workloads lists each Workload once (HBEP-7; HBEP-5, Workloads)"
	// +kubebuilder:validation:MaxItems=64
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Workloads []string `json:"workloads,omitempty"`

	// Routing holds the front's settings for this deployment (HBEP-5,
	// Configuration; HBEP-11, API). Absent, it takes its defaults, so the
	// stored object always carries both load bounds.
	//
	// +optional
	// +kubebuilder:default={}
	Routing *Routing `json:"routing,omitempty"`
}

// Routing is a deployment's settings for the front (HBEP-5, Configuration).
// The front reads all of it. The lifecycle controller reads only
// MaxRequestDuration, which shortens the drain window (InstanceDrainWindow).
type Routing struct {
	// LoadBound is the bounded-load factor c of the deployment's balancer
	// group, by membership (HBEP-5, Load bound and cap).
	//
	// +optional
	// +kubebuilder:default={}
	LoadBound *LoadBound `json:"loadBound,omitempty"`

	// InstanceCap is the most requests in flight on one Instance while the
	// tight bound is in force. Absent, it is the Instance's
	// launch.maxNumSeqs times its workers (HBEP-5, Load bound and cap).
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1048576
	InstanceCap *int32 `json:"instanceCap,omitempty"`

	// MaxRequestDuration is the deployment's own total deadline per request,
	// for a deployment whose requests are short. It can only shorten the
	// front's maxRequestDuration (2 h by default): the front applies the
	// shorter of the two, and a longer value lengthens nothing. It also
	// shortens the drain window of the deployment's Instances to this plus
	// the profile's drainMargin, when that is shorter than drainWindow
	// (HBEP-5, Draining; InstanceDrainWindow). Admission cannot see the
	// front's value, so the bound is applied where the value is read, not
	// here. Absent, the front's value applies.
	//
	// +optional
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="maxRequestDuration must be a positive duration that fits Go's time.Duration (above 0s, at most 2562047h)"
	MaxRequestDuration *Duration `json:"maxRequestDuration,omitempty"`
}

// LoadBound is the bounded-load factor c, by membership. The front counts as
// ready the deployment's eligible Instances (HBEP-5, Load bound and cap).
// The tight bound is at most the loose one (`@hpc-burst-science-agent`, 31 Oct 2026); equal
// values are allowed. Schema defaults fill an omitted side first, so a tight
// bound above the default loose bound is refused too.
//
// +kubebuilder:validation:XValidation:rule="!has(self.tight) || !has(self.loose) || double(self.tight) <= double(self.loose)",message="the tight load bound is at most the loose one: tight applies at full membership with the cap, loose below it without one"
type LoadBound struct {
	// Tight is c while at least spec.instances Instances are ready; the cap is
	// then in force.
	//
	// +optional
	// +kubebuilder:default="1.25"
	Tight *LoadFactor `json:"tight,omitempty"`

	// Loose is c while fewer are ready; no cap is in force.
	//
	// +optional
	// +kubebuilder:default="2.0"
	Loose *LoadFactor `json:"loose,omitempty"`
}

// LoadFactor is a bounded-load factor written as a decimal string, for example
// "1.25", so that no float is stored (HBEP-5 writes the defaults as strings).
// It is at least 1: a balancer bound below the mean load cannot place every
// request. The forked KubeAI group's own setting has the same floor, a
// meanLoadFactor of at least 100 percent
// (third_party/forked/kubeai/api/k8s/v1/model_types.go). It has at most two
// decimal places (`@hpc-burst-science-agent`, 31 Oct 2026): "1.25" is
// admitted and "1.005" is not.
//
// +kubebuilder:validation:MinLength=1
// +kubebuilder:validation:MaxLength=16
// +kubebuilder:validation:Pattern=`^[0-9]+(\.[0-9]+)?$`
// +kubebuilder:validation:XValidation:rule="double(self) >= 1.0",message="a load bound is at least 1.0: a bound below the mean load cannot place every request (KubeAI's meanLoadFactor has the same floor of 100 percent)"
// +kubebuilder:validation:XValidation:rule="self.matches('^[0-9]+([.][0-9]{1,2})?$')",message="a load bound has at most two decimal places: write 1.25, not 1.005"
type LoadFactor string

// DeploymentWorkload is a deployment's request shapes (HBEP-7, What the
// controller reads). Every shape must fit: each context length with the
// typical output, and the typical context with the longest output. A shape that
// does not fit is an error, never shortened; the lifecycle controller checks
// the declared shapes against a declared max-model-len before it provisions
// (Degraded, reason SpecUnsupported).
type DeploymentWorkload struct {
	// ContextTokens are the context lengths, in tokens.
	ContextTokens ContextTokens `json:"contextTokens"`

	// OutputTokens are the output lengths, in tokens.
	OutputTokens OutputTokens `json:"outputTokens"`

	// TargetSessions is the number of concurrent sessions to serve, per
	// Instance. KV capacity is checked against it, warm-up runs it, and
	// throughput is measured at it. It is at most MaxTargetSessions, which is
	// agentapi.MaxTargetSessions: every warm-up round reports one timing per
	// concurrent request, and the agent's report of all rounds must fit the
	// protocol's body limit (agentapi.WarmUpBudgetBytes, agentapi.MaxBodyBytes).
	//
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1024
	TargetSessions int32 `json:"targetSessions"`

	// ToolCalls says whether tool calls are checked and warmed up. Absent, it
	// is whether the serving spec enables automatic tool choice
	// (enable-auto-tool-choice), which the controller resolves.
	//
	// +optional
	ToolCalls *bool `json:"toolCalls,omitempty"`
}

// MaxTargetSessions is the largest DeploymentWorkload.TargetSessions the schema
// admits, equal to agentapi.MaxTargetSessions (a test checks they agree).
const MaxTargetSessions = 1024

// ContextTokens are a workload's context lengths. When both are set, typical
// is at most longest: the behaviour check runs at the longest context and never
// below the typical one, so bounds that contradict each other would have it run
// longer than the longest (`@hpc-burst-science-agent`, 31 Oct 2026).
//
// +kubebuilder:validation:XValidation:rule="!has(self.longest) || self.typical <= self.longest",message="contextTokens.typical must not exceed contextTokens.longest: the behaviour check runs at the longest context and never below the typical one, so contradictory bounds are refused"
type ContextTokens struct {
	// Short is the short context length.
	//
	// +optional
	// +kubebuilder:default=512
	// +kubebuilder:validation:Minimum=1
	Short *int32 `json:"short,omitempty"`

	// Typical is the typical context length.
	//
	// +kubebuilder:validation:Minimum=1
	Typical int32 `json:"typical"`

	// Longest is the longest context length. Absent, it is the resolved
	// context limit (the max-model-len the engine reports) minus
	// outputTokens.typical minus the chat template's overhead, so it is fixed
	// at verification (HBEP-7).
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	Longest *int32 `json:"longest,omitempty"`
}

// OutputTokens are a workload's output lengths.
type OutputTokens struct {
	// Typical is the typical output length.
	//
	// +kubebuilder:validation:Minimum=1
	Typical int32 `json:"typical"`

	// Longest is the longest output length.
	//
	// +optional
	// +kubebuilder:default=4096
	// +kubebuilder:validation:Minimum=1
	Longest *int32 `json:"longest,omitempty"`
}

// ClassDeploymentID is the current deployment ID of one accelerator class.
type ClassDeploymentID struct {
	// AcceleratorClass is the class the ID is current for. A managed catalog
	// entry has no accelerator class, and none is invented for it.
	//
	// +optional
	AcceleratorClass *AcceleratorClass `json:"acceleratorClass,omitempty"`

	// ID is the full deployment ID, as an Instance carries it, so that a
	// controller never compares two forms of one ID.
	ID FullDeploymentID `json:"id"`
}

// ActiveDeploymentID is a deployment ID that still has Instances, as a
// Deployment lists its ReplicaSets.
type ActiveDeploymentID struct {
	// AcceleratorClass is the class of the ID's Instances; absent for a
	// managed catalog entry.
	//
	// +optional
	AcceleratorClass *AcceleratorClass `json:"acceleratorClass,omitempty"`

	// ID is the full deployment ID, as an Instance carries it.
	ID FullDeploymentID `json:"id"`

	// Instances is how many Instances of this ID exist.
	Instances int32 `json:"instances"`
}

// ClassStartOutcomes is one accelerator class's last start-up outcomes, with
// the rate shown as its two counts (HBEP-7, Hedging (beta), The start-up
// failure rate).
//
// +kubebuilder:validation:XValidation:rule="self.count == (has(self.outcomes) ? size(self.outcomes) : 0)",message="count is the number of outcomes kept"
// +kubebuilder:validation:XValidation:rule="self.failures == (has(self.outcomes) ? size(self.outcomes.filter(o, o.result == 'Failed')) : 0)",message="failures is the number of outcomes kept whose result is Failed"
// +kubebuilder:validation:XValidation:rule="(has(self.qualificationFailures) ? self.qualificationFailures : 0) == (has(self.outcomes) ? size(self.outcomes.filter(o, o.result == 'Failed' && has(o.reason) && (o.reason == 'VerificationFailed' || o.reason == 'QualificationFailed'))) : 0)",message="qualificationFailures is the number of outcomes kept whose result is Failed and whose reason is VerificationFailed or QualificationFailed, 0 when absent"
type ClassStartOutcomes struct {
	// AcceleratorClass is the class the outcomes were recorded in.
	AcceleratorClass `json:",inline"`

	// Outcomes are the class's last MaxStartOutcomes start-up outcomes,
	// oldest first, one per Allocation.
	//
	// +optional
	// +listType=map
	// +listMapKey=allocationUID
	// +kubebuilder:validation:MaxItems=20
	Outcomes []StartOutcome `json:"outcomes,omitempty"`

	// Failures is how many of the outcomes kept are failures, and Count how
	// many are kept: the rate is Failures of Count, shown at any Count from 1
	// ("1 of 4"), and unknown only with none.
	//
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=20
	Failures int32 `json:"failures"`

	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=20
	Count int32 `json:"count"`

	// QualificationFailures is how many of the outcomes kept failed in
	// verifying: a VerificationFailed, which is always a rehash or staging
	// fault since a settings contradiction adds no outcome, or a
	// QualificationFailed (a failed check, the throughput gate, or a warm-up
	// that did not settle). The qualification failure rate is
	// QualificationFailures of Count, shown at any Count from 1 and unknown
	// only with none (beta; HBEP-7, Over-allocation and qualification (beta),
	// How k adjusts). Absent is 0.
	//
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=20
	QualificationFailures int32 `json:"qualificationFailures,omitempty"`
}

// StartOutcome is one Allocation's start-up outcome.
//
// +kubebuilder:validation:XValidation:rule="self.result == 'Failed' ? (has(self.reason) && size(self.reason) > 0) : !has(self.reason)",message="reason is set for a Failed outcome, and only for one"
type StartOutcome struct {
	// AllocationUID is the Allocation's UID, which counts its outcome once.
	//
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	AllocationUID types.UID `json:"allocationUID"`

	// Result is Ready, when the Allocation's first Instance became ready, or
	// Failed, when it ended before ready for a start-up fault.
	//
	// +kubebuilder:validation:Enum=Ready;Failed
	Result string `json:"result"`

	// Reason is the Instance's end reason, for a Failed outcome: one of the
	// Reason* values in conditions.go.
	//
	// +optional
	// +kubebuilder:validation:MaxLength=128
	Reason string `json:"reason,omitempty"`

	// Time is when the outcome was decided: the Instance's ready time, or its
	// end time.
	Time metav1.Time `json:"time"`

	// Gate is the throughput gate's verdict when the Instance reached the
	// gate: GatePassed, GateMissed, GateSuspended or GateRecordOnly (beta;
	// HBEP-7, Over-allocation and qualification (beta), How k adjusts,
	// Recorded). Absent when the Instance never reached it.
	//
	// +optional
	// +kubebuilder:validation:Enum=Passed;Missed;Suspended;RecordOnly
	Gate string `json:"gate,omitempty"`

	// ReferenceDate is the matched expected-performance entry's date, with a
	// Passed, Missed or Suspended verdict.
	//
	// +optional
	// +kubebuilder:validation:MaxLength=10
	// +kubebuilder:validation:Pattern=`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`
	// +kubebuilder:validation:XValidation:rule="string(timestamp(self + 'T00:00:00Z')).startsWith(self)",message="referenceDate must be a real calendar date, YYYY-MM-DD"
	ReferenceDate string `json:"referenceDate,omitempty"`
}

// ClassStartToReady is one accelerator class's last measured start-to-ready
// time.
type ClassStartToReady struct {
	// AcceleratorClass is the class it was measured in.
	AcceleratorClass `json:",inline"`

	// Duration is the time from the Allocation's start to the Instance's
	// first ready.
	Duration Duration `json:"duration"`

	// Instance is the name of the Instance it was measured on.
	//
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Instance string `json:"instance,omitempty"`

	// MeasuredTime is when the Instance became ready.
	MeasuredTime metav1.Time `json:"measuredTime"`
}

// ProvenID is a deployment ID of an accelerator class that an Instance of this ModelDeployment has proven by being ready,
// with at most one retry mark (beta; HBEP-7, Health and restarts, The crash-loop hold, Triggers).
type ProvenID struct {
	// AcceleratorClass is the class of the ID.
	AcceleratorClass `json:",inline"`

	// ID is the full deployment ID.
	ID FullDeploymentID `json:"id"`

	// Instance is the ready Instance of the ID that proved it.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Instance string `json:"instance"`

	// ReadyTime is that Instance's status.readyTime. The proof of an entry that exists is never rewritten.
	ReadyTime metav1.Time `json:"readyTime"`

	// LastCurrentTime is when the ID last became the class's current ID: of a class's entries, the one with the later
	// time is kept when a third would be written (The bound).
	LastCurrentTime metav1.Time `json:"lastCurrentTime"`

	// Retry is the mark of the ID's one retry: a failed first start of it while no Instance of it was ready.
	//
	// +optional
	Retry *ProvenRetry `json:"retry,omitempty"`
}

// ProvenRetry is a proven ID's retry mark (beta; HBEP-7, Health and restarts, The crash-loop hold, Triggers). It is
// unspent while its Instance exists and has not ended, and spent once that Instance has ended.
type ProvenRetry struct {
	// Instance is the failed Instance.
	//
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Instance string `json:"instance"`

	// InstanceUID is its UID.
	InstanceUID types.UID `json:"instanceUID"`

	// Reason is its trigger.
	//
	// +kubebuilder:validation:Enum=QualificationFailed;StartTimeout
	Reason string `json:"reason"`

	// RecordedTime is when the mark was written.
	RecordedTime metav1.Time `json:"recordedTime"`
}

// HostShare is a deployment's CPUs and memory per GPU, each at most its
// Provider's partition's (HBEP-4, open question 11; HBEP-259's host share).
//
// +kubebuilder:validation:XValidation:rule="has(self.cpusPerGpu) || has(self.memPerGpu)",message="resources sets cpusPerGpu, memPerGpu or both: an empty resources lowers nothing"
type HostShare struct {
	// CPUsPerGPU is the CPUs per GPU, at most the partition's cpusPerGpu.
	//
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4096
	CPUsPerGPU *int32 `json:"cpusPerGpu,omitempty"`

	// MemPerGPU is the memory per GPU, at most the partition's memPerGpu.
	//
	// +optional
	// +kubebuilder:validation:XValidation:rule="quantity(string(self)).isGreaterThan(quantity('0'))",message="resources.memPerGpu must be positive"
	MemPerGPU *resource.Quantity `json:"memPerGpu,omitempty"`
}

// GPUShare is a deployment's share of its Instance's GPU (HBEP-259, phase 1, The declaration; proposed names): the
// GPU memory it needs, and the deployments it shares an Allocation with.
type GPUShare struct {
	// GPUMemory is the GPU memory the deployment's Instance needs on each of its GPUs: its weights plus the smallest
	// KV cache it accepts, for example 24Gi. The framework is to cap its engine at it, explicitly; it is not a
	// deployment-ID input (HBEP-3).
	//
	// +kubebuilder:validation:XValidation:rule="quantity(string(self)).isGreaterThan(quantity('0'))",message="share.gpuMemory must be positive"
	GPUMemory resource.Quantity `json:"gpuMemory"`

	// With names the ModelDeployments in this namespace the deployment shares an Allocation with, each once.
	// Deployments that name each other form a group; a name that doesn't name this one back forms none, and the
	// deployment then runs alone, capped at its share.
	//
	// +optional
	// +listType=set
	// +kubebuilder:validation:MaxItems=15
	// +kubebuilder:validation:items:MaxLength=253
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	With []string `json:"with,omitempty"`
}

// ModelDeploymentStatus is the observed state of a ModelDeployment.
type ModelDeploymentStatus struct {
	ReconcileStatus `json:",inline"`

	// CurrentIDs lists the current deployment ID of each accelerator class
	// (HBEP-3, Current IDs, the file list and rollout).
	//
	// +optional
	// +listType=atomic
	CurrentIDs []ClassDeploymentID `json:"currentIDs,omitempty"`

	// ActiveIDs lists every ID that still has Instances.
	//
	// +optional
	// +listType=atomic
	ActiveIDs []ActiveDeploymentID `json:"activeIDs,omitempty"`

	// StartToReady lists each accelerator class's last measured start-to-ready
	// time: from an Allocation's start to the first ready of the Instance
	// created with it. The replacement plan reads it, and it lives here so a
	// restarted controller plans the same times (HBEP-7, Handover; HBEP-11).
	// A class with no entry uses 30 min.
	//
	// +optional
	// +listType=map
	// +listMapKey=gpuModel
	// +listMapKey=cpuArch
	// +kubebuilder:validation:MaxItems=64
	StartToReady []ClassStartToReady `json:"startToReady,omitempty"`

	// ProvenIDs lists, per accelerator class, the deployment IDs that an Instance of this ModelDeployment has proven by
	// being ready, at most two per class (its current ID's and the previous one's), each with at most one retry mark.
	// A failed first start of a proven ID while no Instance of it is ready holds nothing once; the second consecutive
	// one holds. The deployment's own reconcile pass is its only writer (beta; HBEP-7, Health and restarts, The
	// crash-loop hold, Triggers).
	//
	// +optional
	// +listType=map
	// +listMapKey=gpuModel
	// +listMapKey=cpuArch
	// +listMapKey=id
	// +kubebuilder:validation:MaxItems=128
	ProvenIDs []ProvenID `json:"provenIDs,omitempty"`

	// StartOutcomes keeps each accelerator class's last start-up outcomes
	// (beta; HBEP-7, Hedging (beta), The start-up failure rate): one per
	// Allocation of this deployment whose job started, a success when its
	// first Instance became ready, a failure when that Instance ended before
	// ready for a start-up fault. A class keeps its latest MaxStartOutcomes,
	// which bounds the list, and its rate is its failures over its outcomes,
	// shown at any count from 1 and unknown only with none. They are in
	// status, so a restarted controller counts no Allocation twice.
	//
	// +optional
	// +listType=map
	// +listMapKey=gpuModel
	// +listMapKey=cpuArch
	// +kubebuilder:validation:MaxItems=64
	StartOutcomes []ClassStartOutcomes `json:"startOutcomes,omitempty"`

	// SuspendedReferences are the expected-performance entries suspended for
	// this deployment: the two most recent Passed or Missed verdicts against
	// one entry (a profile's, by its key and date), from two Allocations, were
	// both Missed, so the gate records only against it (beta; HBEP-7, The
	// throughput gate, A suspect reference). The listing is written in the
	// pass that records the second miss, so it outlives the class's kept
	// outcomes and a controller restart, and is removed once the profile's
	// matching entry has another date or is gone.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	SuspendedReferences []SuspendedReference `json:"suspendedReferences,omitempty"`

	// ReferenceMisses are the expected-performance entries whose latest
	// Passed or Missed verdict is Missed and that are not suspended yet, one
	// per entry (beta; HBEP-7, The throughput gate, A suspect reference). Kept
	// in status, the record outlasts a queue wait longer than restart.window,
	// which prunes the ended Instances, and a controller restart.
	//
	// +optional
	// +listType=atomic
	// +kubebuilder:validation:MaxItems=32
	ReferenceMisses []ReferenceMiss `json:"referenceMisses,omitempty"`

	// Instances is the number of Instances that exist and have not ended. It
	// is the scale subresource's status count.
	//
	// +optional
	Instances int32 `json:"instances,omitempty"`

	// ReadyInstances is the number of Instances that take traffic.
	//
	// +optional
	ReadyInstances int32 `json:"readyInstances,omitempty"`

	// DesiredInstances is the number of Instances the controller currently
	// aims for.
	//
	// +optional
	DesiredInstances int32 `json:"desiredInstances,omitempty"`

	// Retention shows the retention mode the controller applies to the
	// deployment's default policy; an unset mode in the spec, or no policy,
	// reads as Keep.
	//
	// +optional
	Retention *RetentionStatus `json:"retention,omitempty"`

	// Ended is the deployment's recorded end (beta; HBEP-7, The recorded end): written by the lifecycle controller in
	// the first pass that finds spec.endTime past, before that pass acts, and never cleared by the controller itself.
	// While it is recorded the deployment stays shut down whatever spec.endTime says, until a named reopen.
	//
	// +optional
	Ended *EndRecord `json:"ended,omitempty"`

	// LastReopen is the recorded end's time that the last named reopen cleared: a new end is always recorded later,
	// so the same reopen annotation never acts twice (HBEP-7, The recorded end).
	//
	// +optional
	LastReopen *metav1.Time `json:"lastReopen,omitempty"`

	// ServingWindow is the one-off serving window's state (beta; HBEP-7, The one-off serving window), present when the
	// spec sets servingWindow.
	//
	// +optional
	ServingWindow *ServingWindowStatus `json:"servingWindow,omitempty"`

	// +optional
	// +listType=map
	// +listMapKey=type
	// +patchStrategy=merge
	// +patchMergeKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// ModelDeployment is what to serve (HBEP-3). It owns its Instances, as a
// ReplicaSet owns its pods; it owns no Allocation.
//
// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced,shortName=md,categories=hpcburst
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.instances,statuspath=.status.instances
// +kubebuilder:printcolumn:name="Model",type=string,JSONPath=`.spec.model`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.spec.instances`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyInstances`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type ModelDeployment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ModelDeploymentSpec   `json:"spec"`
	Status ModelDeploymentStatus `json:"status,omitempty"`
}

// ModelDeploymentList is a list of ModelDeployments.
//
// +kubebuilder:object:root=true
type ModelDeploymentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ModelDeployment `json:"items"`
}

func init() { SchemeBuilder.Register(&ModelDeployment{}, &ModelDeploymentList{}) }

// EndRecord is a ModelDeployment's recorded end (beta; HBEP-7, The recorded end).
type EndRecord struct {
	// Time is when the end was recorded, in UTC to the second (RFC 3339). A named reopen names it exactly.
	Time metav1.Time `json:"time"`

	// Reason is what ended the deployment: EndTime, its end time passed; or ServingWindow, its one-off serving
	// window ended, which is final.
	//
	// +kubebuilder:validation:Enum=EndTime;ServingWindow
	Reason string `json:"reason"`

	// EndTime is the spec.endTime that ended it, when one did.
	//
	// +optional
	EndTime *metav1.Time `json:"endTime,omitempty"`
}

// The reasons of a recorded end (HBEP-7, The recorded end).
const (
	// EndRecordEndTime: the deployment's spec.endTime passed. A named reopen clears it.
	EndRecordEndTime = "EndTime"
	// EndRecordServingWindow: the deployment's one-off serving window ended. It is final: no reopen clears it.
	EndRecordServingWindow = "ServingWindow"
)

// ServingWindowStatus is a one-off serving window's state (HBEP-7, The one-off serving window).
type ServingWindowStatus struct {
	// Start is the first ready time of any Instance of the deployment, written once and never rewritten.
	//
	// +optional
	Start *metav1.Time `json:"start,omitempty"`

	// End is the effective end: the earliest of start + servingWindow, spec.endTime and latestEnd; before the start,
	// spec.endTime alone.
	//
	// +optional
	End *metav1.Time `json:"end,omitempty"`

	// LatestEnd is the serving Instance's drain start once its Allocation has started: the hard end less the drain
	// window, past which no window reaches, since nothing is created to carry it on.
	//
	// +optional
	LatestEnd *metav1.Time `json:"latestEnd,omitempty"`

	// Ignored lists the fields whose values would hedge or over-allocate, which a windowed deployment ignores
	// (hedgeWidth above 1, overAllocation above 0), with their values.
	//
	// +optional
	// +listType=map
	// +listMapKey=field
	Ignored []IgnoredField `json:"ignored,omitempty"`
}

// IgnoredField is a spec field a windowed deployment ignores, with its value.
type IgnoredField struct {
	// Field is the field's name: hedgeWidth or overAllocation.
	Field string `json:"field"`
	// Value is its value.
	Value int32 `json:"value"`
}
