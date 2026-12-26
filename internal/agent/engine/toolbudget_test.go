package engine

import (
	"context"
	"fmt"
	"testing"

	"github.com/groundnuty/plgrid-llmlab-hpc-burst/internal/agent/enginedouble"
	"github.com/groundnuty/plgrid-llmlab-hpc-burst/pkg/agentapi"
)

// The tool-call smoke test's answer budget follows the workload's typical
// output on a model with a reasoning parser: it asks for the larger of 128 and
// OutputTypical, plus the 4,096 reasoning tokens (HBEP-7, Instance start,
// Reasoning models; amended 2026-12-26, #834). A model without a reasoning
// parser is asked for 128, whatever the workload. The budgets below are
// written out by hand, never computed by the code under test, and are read
// from what reached the engine: the max_tokens of the first request that
// offered tools, which is the smoke test's (the behaviour check's, also with
// tools here, comes after it). Going through Qualify pins the call site too:
// a smoke test that is not handed the typical output would ask for 4,224 in
// the first case, or 128 in the third.
func TestToolCallBudgetFollowsTypicalOutput(t *testing.T) {
	for _, tc := range []struct {
		name          string
		reasoning     bool
		outputTypical int32
		want          int
	}{
		{"reasoning parser, typical output 11904", true, 11904, 16000},
		{"reasoning parser, typical output 64 (the floor of 128)", true, 64, 4224},
		{"reasoning parser, typical output 128", true, 128, 4224},
		{"reasoning parser, typical output 129", true, 129, 4225},
		{"no reasoning parser, typical output 11904", false, 11904, 128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sh := shapes
			sh.OutputTypical = tc.outputTypical
			sh.OutputLongest = max(sh.OutputLongest, tc.outputTypical)
			c, rec := doubleWith(t, "", nil, nil, WithReasoning(tc.reasoning))
			res := c.Qualify(context.Background(), agentapi.QualifyRequest{Shapes: sh, ToolCalls: true}, testGreedy)
			if o := outcomeOf(t, res, agentapi.CheckToolCall); !o.Passed {
				t.Errorf("tool-call check: %s %q, want passed", o.Reason, o.Message)
			}
			got := rec.maxTokensOf(true)
			if len(got) != 2 {
				t.Fatalf("max_tokens of the requests with tools = %v, want two (the smoke test, then the behaviour check)", got)
			}
			if got[0] != tc.want {
				t.Errorf("max_tokens of the tool-call smoke test = %d, want %d", got[0], tc.want)
			}
		})
	}
}

// The smoke test's budget never exceeds the max_model_len the engine reports:
// vLLM refuses a max_tokens above max_model_len outright (TokenizeParams,
// renderers/params.py:279-291 in v0.35.0), before it would clamp one at or
// below it to what the prompt leaves (get_max_tokens). A reasoning workload
// whose typical output is near the window (13,000 on a 16,384-token engine)
// would otherwise ask for 17,096 and have the request refused. The engine
// double refuses the same way (enginedouble's overWindow), so the request it
// records must carry 16,384, written out by hand, and the check must pass.
func TestToolCallBudgetStaysWithinMaxModelLen(t *testing.T) {
	sh := shapes
	sh.OutputTypical = 13000
	sh.OutputLongest = 13000
	c, rec := doubleWith(t, "", func(cfg *enginedouble.Config) { cfg.MaxModelLen = 16384 }, nil, WithReasoning(true))
	res := c.Qualify(context.Background(), agentapi.QualifyRequest{Shapes: sh, ToolCalls: true}, testGreedy)
	if o := outcomeOf(t, res, agentapi.CheckToolCall); !o.Passed {
		t.Errorf("tool-call check: %s %q, want passed", o.Reason, o.Message)
	}
	got := rec.maxTokensOf(true)
	if len(got) == 0 || got[0] != 16384 {
		t.Errorf("max_tokens of the requests with tools = %v, want the smoke test's first, at 16384", got)
	}
}

// A model that reasons for 6,000 tokens before its tool call passes the
// smoke test when the workload's typical output leaves room for that (4,096 +
// 4,096 = 8,192 tokens), and still fails it, with ReasoningBudgetExhausted,
// when the typical output is 128 (128 + 4,096 = 4,224 tokens). The engine
// double spends exactly reasoning-first tokens reasoning, then answers with the
// call; a smaller max_tokens leaves no answer, finish "length".
func TestToolCallReasoningRoomFollowsTypicalOutput(t *testing.T) {
	for _, tc := range []struct {
		outputTypical int32
		pass          bool
	}{
		{4096, true},
		{128, false},
	} {
		t.Run(fmt.Sprintf("typical output %d", tc.outputTypical), func(t *testing.T) {
			sh := shapes
			sh.OutputTypical = tc.outputTypical
			sh.OutputLongest = max(sh.OutputLongest, tc.outputTypical)
			c, _ := doubleWith(t, "reasoning-first=6000", nil, nil, WithReasoning(true))
			res := c.Qualify(context.Background(), agentapi.QualifyRequest{Shapes: sh, ToolCalls: true}, testGreedy)
			o := outcomeOf(t, res, agentapi.CheckToolCall)
			switch {
			case tc.pass && !o.Passed:
				t.Errorf("tool-call check: %s %q, want passed (6,000 reasoning tokens fit an 8,192-token budget)", o.Reason, o.Message)
			case !tc.pass && (o.Passed || o.Reason != agentapi.ReasonReasoningBudgetExhausted):
				t.Errorf("tool-call check: passed %v, reason %q, %q; want a ReasoningBudgetExhausted failure (6,000 reasoning tokens do not fit 4,224)", o.Passed, o.Reason, o.Message)
			}
		})
	}
}

// The behaviour check's budget never exceeds the max_model_len the engine
// reports either. On a reasoning model it asks for the typical output plus
// 4,096: at a typical output of 3,000 on a 6,000-token engine that is 7,096,
// which vLLM (and the engine double, its overWindow) refuses outright, so the
// check would fail as a refused request. Capped, the engine receives 6,000,
// written out by hand, and the check passes. With tool calls on, the
// behaviour check is the second request that offers tools.
func TestBehaviourBudgetStaysWithinMaxModelLen(t *testing.T) {
	sh := shapes
	sh.OutputTypical = 3000
	sh.OutputLongest = 3000
	c, rec := doubleWith(t, "", func(cfg *enginedouble.Config) { cfg.MaxModelLen = 6000 }, nil, WithReasoning(true))
	res := c.Qualify(context.Background(), agentapi.QualifyRequest{Shapes: sh, ToolCalls: true}, testGreedy)
	if o := outcomeOf(t, res, agentapi.CheckBehaviour); !o.Passed {
		t.Errorf("behaviour check: %s %q, want passed", o.Reason, o.Message)
	}
	got := rec.maxTokensOf(true)
	if len(got) != 2 || got[1] != 6000 {
		t.Errorf("max_tokens of the requests with tools = %v, want the behaviour check's (the second) at 6000", got)
	}
}

// Warm-up's tool-call shape, which asks for the typical output plus 4,096 on a
// reasoning model, is capped at the engine's max_model_len too: 3,000 + 4,096 =
// 7,096 on a 6,000-token engine would be refused, and a failed request fails
// the warm-up round. Capped, the engine receives 6,000, written out by hand.
// The fixed-length shapes are not capped: the shape fit keeps them inside the
// window, and their min_tokens must equal their max_tokens.
func TestWarmUpToolShapeStaysWithinMaxModelLen(t *testing.T) {
	sh := shapes
	sh.OutputTypical = 3000
	sh.OutputLongest = 3000
	c, rec := doubleWith(t, "", func(cfg *enginedouble.Config) { cfg.MaxModelLen = 6000 }, nil, WithReasoning(true))
	round := c.WarmUpRound(context.Background(), 1, agentapi.WarmUpRequest{Shapes: sh, ToolCalls: true, TargetSessions: 1}, testGreedy)
	var found bool
	for _, q := range round.Requests {
		if q.Shape == agentapi.ShapeToolCall {
			found = true
			if q.Error != "" {
				t.Errorf("tool-call shape: error %q, want none", q.Error)
			}
		}
	}
	if !found {
		t.Fatal("no tool-call request in the round")
	}
	if got := rec.maxTokensOf(true); len(got) != 1 || got[0] != 6000 {
		t.Errorf("max_tokens of the tool-call shape = %v, want [6000]", got)
	}
}
