#!/usr/bin/env python3
"""The goldens of fixtures.go: the deployment IDs of the fixtures' family, computed independently of the Go code.

RFC 8785 (JCS) of an object whose keys and strings are ASCII is the object with its keys sorted bytewise and no whitespace, which json.dumps gives with
sort_keys=True and separators=(",", ":"). The ID is the SHA-256 of that text (HBEP-3, scheme v1). This script is checked against the repository's own vector 06 before it
prints anything (pkg/deploymentid/testdata/vectors, which Python and Node already cross-check), and fixtures_test.go checks its output against the controller's own
functions. Run it from this directory: python3 golden.py
"""
import hashlib
import json
import os
import sys


def sha(s):
    return hashlib.sha256(s.encode("utf-8")).hexdigest()


def jcs_id(obj):
    canon = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(canon).hexdigest(), canon.decode("utf-8")


def served(repo, rev, version, digest, flags, env, template_sha, gpu, cpu, files):
    return {"scheme": "v1", "kind": "served", "checkpoint": {"repository": repo, "revision": rev},
            "engine": {"name": "vllm", "version": version, "image_digest": digest}, "flags": flags, "env": env,
            "chat_template_sha256": template_sha, "accelerator": {"gpu_model": gpu, "cpu_arch": cpu}, "files": files}


def check_against_vector_06():
    vectors = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "pkg", "deploymentid", "testdata", "vectors", "06-template-from-tokenizer-config")
    default = "{% for m in messages %}<|{{ m.role }}|>\n{{ m.content }} →\n{% endfor %}<|assistant|>\n"
    obj = served("example-org/example-reasoner-32b", "1" * 40, "0.32.0", "sha256:" + "9" * 64,
                 {"tensor-parallel-size": "2", "reasoning-parser": "deepseek_r1", "chat-template-content-format": "string"}, {"VLLM_USE_DEEP_GEMM": "0"},
                 sha(default), "H100", "x86_64",
                 [{"path": "model.safetensors.index.json", "sha256": "b" * 64}, {"path": "tokenizer_config.json", "sha256": "a" * 64}])
    got, _ = jcs_id(obj)
    want = open(os.path.join(vectors, "sha256.txt")).read().split()[0]
    if got != want:
        sys.exit("this script computes %s for vector 06, the repository says %s: it is not to be trusted" % (got, want))


FILES = [{"path": "config.json", "sha256": "3" * 64}, {"path": "model.safetensors", "sha256": "4" * 64}]
TEMPLATE = "{% for m in messages %}{{ m.role }}: {{ m.content }}\n{% endfor %}"
STALE_TEMPLATE = "{{ messages }} (the template the spec had when the Instance started)"
ALL_FLAGS = {"max-model-len": "262144", "enable-auto-tool-choice": "true", "tool-call-parser": "qwen3_coder"}
FAMILY = {
    "standard (DeployID)": (ALL_FLAGS, TEMPLATE),
    "stale (StaleID)": (ALL_FLAGS, STALE_TEMPLATE),
    "no tool flags (NoTool)": ({"max-model-len": "262144"}, TEMPLATE),
    "no max-model-len flag (NoLen)": ({"enable-auto-tool-choice": "true", "tool-call-parser": "qwen3_coder"}, TEMPLATE),
}

if __name__ == "__main__":
    check_against_vector_06()
    for name, (flags, template) in FAMILY.items():
        obj = served("example-org/example-model-mini-ckpt", "0123456789abcdef0123456789abcdef01234567", "0.35.0", "sha256:" + "ab12cd34" * 8, flags, {}, sha(template), "A100", "x86_64", FILES)
        full, canon = jcs_id(obj)
        print("%s\n  template sha256 %s\n  ID %s\n  canonical %s" % (name, sha(template), full, canon))
