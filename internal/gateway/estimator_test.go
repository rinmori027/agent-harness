package gateway

import "testing"

func TestEstimateInputTokens_IncludesToolsTemplateOverhead(t *testing.T) {
	msgs := []map[string]any{{"role": "user", "content": "Reply with exactly one word: OK"}}
	noTools := EstimateInputTokens(msgs, nil)
	withOneTool := EstimateInputTokens(msgs, []map[string]any{
		{
			"type": "function",
			"function": map[string]any{
				"name":        "read_file",
				"description": "Read lines from a file.",
				"parameters":  map[string]any{"type": "object"},
			},
		},
	})
	if noTools < 11 {
		t.Fatalf("expected conservative estimate >= 11, got %d", noTools)
	}
	if withOneTool-noTools < 220 {
		t.Fatalf("expected tool template overhead >= 220, got delta %d (noTools=%d withOneTool=%d)", withOneTool-noTools, noTools, withOneTool)
	}
}

func TestOTPMTracker_ModesAndPercentiles(t *testing.T) {
	p75 := NewOTPMTracker(OTPMConfig{Mode: OTPMModeP75, SafetyMargin: 1.10, FixedEstimate: 200, MinSamples: 4})
	p90 := NewOTPMTracker(OTPMConfig{Mode: OTPMModeP90, SafetyMargin: 1.10, FixedEstimate: 200, MinSamples: 4})
	maxM := NewOTPMTracker(OTPMConfig{Mode: OTPMModeMaxTokens})

	// Cold start uses FixedEstimate.
	if got := p75.Estimate("code", "deepseek-flash", 4096); got != 200 {
		t.Fatalf("cold start expected 200, got %d", got)
	}
	if got := maxM.Estimate("code", "deepseek-flash", 4096); got != 4096 {
		t.Fatalf("max_tokens mode expected 4096, got %d", got)
	}

	samples := []int64{100, 120, 140, 150, 160, 180, 200, 220, 400, 800}
	for _, s := range samples {
		p75.Observe("code", "deepseek-flash", s)
		p90.Observe("code", "deepseek-flash", s)
	}
	// P75 of 10 sorted items = index 7 (220) * 1.10 = 242; P90 = index 8 (400) * 1.10 = 440.
	if got := p75.Estimate("code", "deepseek-flash", 4096); got != 242 {
		t.Fatalf("expected P75*1.10 = 242, got %d", got)
	}
	if got := p90.Estimate("code", "deepseek-flash", 4096); got != 440 {
		t.Fatalf("expected P90*1.10 = 440, got %d", got)
	}
}
