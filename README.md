# plgrid-llmlab-hpc-burst

**Serve your own language models on HPC clusters, behind one endpoint that works like PLGrid LLMLab.**

LLMLab gives you shared models through an OpenAI-style API. When you need a model it doesn't host, or more capacity than a shared service can give, and you hold a grant on a Slurm cluster, this framework runs the model there for you. It submits the GPU jobs, starts vLLM in them, checks each model before it serves, and moves your traffic to a fresh job before the old one reaches its time limit. Your clients keep talking to one OpenAI-style endpoint: they change only its address and their key.

It runs on your own Linux machine as a plain user: no root, and no admin help on the cluster.

## How it works

```
                 your Linux machine                        HPC cluster (Slurm)
             ┌──────────────────────────┐   tunnel    ┌──────────────────────────┐
 clients ──► │  front: one OpenAI-style │ ──────────► │  your job: vLLM + agent  │
             │  endpoint, a key each    │             └──────────────────────────┘
             │  controllers (on k3s)    │ ──────────► the next job, ready before
             └────────────┬─────────────┘             the first one's time limit
                          │ optional overflow
                          ▼
                    PLGrid LLMLab
```

You describe two things, and the framework does the rest:
- **where a model may run:** a *Provider*, such as a Slurm partition you hold a grant on, or LLMLab itself;
- **which model to serve:** a *ModelDeployment*, with its checkpoint and engine pinned exactly.

For example (abridged from [`examples/modeldeployment-athena-qwen25-instruct.yaml`](examples/modeldeployment-athena-qwen25-instruct.yaml)):

```yaml
apiVersion: hpcburst.groundnuty.github.io/v1alpha1
kind: ModelDeployment
metadata:
  name: athena-qwen25-instruct
spec:
  model: Qwen/Qwen2.5-1.5B-Instruct      # the name your clients ask for
  source:
    served:
      checkpoint:
        repository: Qwen/Qwen2.5-1.5B-Instruct
        revision: 989aa7980e4cf806f80c7fef2b1adb7bc71aa306
      engine:
        name: vllm
        version: 0.32.0
        image: docker.io/vllm/vllm-openai
        imageDigest: sha256:befccf0e…
  instances: 1
  providers:
    names: [athena-a100]
  # … plus the engine flags, and the workload shapes every served deployment needs:
  # see the full example
```

Once it's ready, a client sends an ordinary request to your machine:

```
curl http://127.0.0.1:8000/v1/chat/completions \
  -H @client.hdr -H 'Content-Type: application/json' \
  -d '{"model": "Qwen/Qwen2.5-1.5B-Instruct", "messages": [{"role": "user", "content": "Hello!"}]}'
```

(`client.hdr` holds `Authorization: Bearer <your key>`, which keeps the key off the command line.)

## Why you might like it

- **One endpoint for everything:** your models on the clusters and LLMLab's, under the same names. A conversation is kept on one copy of its model where load allows, so the prompt cache is reused.
- **It outlives Slurm time limits:** each job is replaced by a fresh one before it ends, and requests in flight get time to finish first.
- **It checks before it serves:** every copy of a model is verified against its pinned checkpoint and engine, and tried on test requests, before it gets traffic.
- **You know which model answered:** every answer names the exact deployment that produced it, so results can be traced.
- **It looks after itself:** a failed engine restarts, a model that won't start is held until it's fixed, and an ended deployment stays ended.
- **It can be a good neighbour on shared clusters:** if you opt in, it caps its GPUs while other users wait, and gives back GPUs it can't use (new in alpha.5, tested on our test rig so far).
- **Commands for day-to-day running:** `hpcburst check` (is the model healthy?), `hpcburst can-submit` (could anything still start or hold a GPU job?), `hpcburst end --now`, `hpcburst up --resume`, and `hpcburst keys` (add or revoke a client's key, no restart).
- **No inbound network needed:** in `host-dialed` mode, the one the quickstart uses, your machine reaches the jobs through the cluster's login node, so no compute node has to reach you.

The [full feature list](docs/features.md) gives each feature's maturity and where it's specified.

## Where it runs

| Where | Status | Run so far |
|---|---|---|
| Sano, `gpu` (A100 80GB) | beta | Serving, handovers between jobs and the operator commands; and [nine models](docs/releases/v0.1.0-alpha.4.md#capability-evidence-not-gate) served for a study in December 2026 |
| Cyfronet Athena (A100) | alpha | Serving and a handover on its `plgrid-now` test partition |
| Cyfronet Helios (GH200) | beta | Its conformance run; serving to come when the GH200 nodes return |
| PLGrid LLMLab | alpha | As the overflow route behind the same endpoint |

[Where each has run](docs/features.md#providers-and-what-has-run-on-each) links every live run.

## Get started

The latest release is **[v0.1.0-alpha.6](https://github.com/groundnuty/plgrid-llmlab-hpc-burst/releases/tag/v0.1.0-alpha.6)**, a pre-release for Linux on x86_64. [Its notes](docs/releases/v0.1.0-alpha.6.md) say what's new and what was tested.

You need a Linux machine you can use as a plain user, a GPU grant on one of the clusters above, and an ssh key for its login node. Then:
1. Download `hpcburst-v0.1.0-alpha.6-linux-amd64.tar.gz` and `SHA256SUMS` from the release page, or build from the tag with Go 1.26.
2. Follow the **[quickstart](docs/quickstart.md)**: it takes you from there to your first answered request.

## Documentation

- [Quickstart](docs/quickstart.md): from download to your first request.
- [Operations guide](docs/operations.md): what each status and condition means, and what to do about it.
- [Commands](docs/agent-cli.md): the operator and agent commands.
- [Features](docs/features.md): everything on `main`, with its maturity, and where each Provider has run.
- [Examples](examples) and [platform profiles](profiles/README.md).
- [Release notes](docs/releases).
- For contributors: [development](docs/development.md), and the design decisions in the [HBEP index](hbep/README.md).

## Status

This is an **alpha** (API `v1alpha1`), built for and first used by a research study. It's for one user on one machine, and the engine is vLLM. Each release's notes list what was measured, and the limits that still apply.

## Licence

Apache-2.0; see [`LICENSE`](LICENSE). Copied code under `third_party/forked/` keeps its own licence.
