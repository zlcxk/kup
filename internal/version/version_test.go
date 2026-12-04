package version

import "testing"

func TestParse(t *testing.T) {
	cases := []struct {
		in      string
		want    Version
		wantErr bool
	}{
		{"1.34.13", Version{1, 34, 13, ""}, false},
		{"v1.34.13", Version{1, 34, 13, ""}, false},
		{"v1.34.0-rc.1", Version{1, 34, 0, "rc.1"}, false},
		{"1.34", Version{}, true},
		{"1.34.x", Version{}, true},
		{"", Version{}, true},
		{"1.34.13-", Version{}, true},
		{"1.34.13+meta", Version{}, true},
	}
	for _, c := range cases {
		got, err := Parse(c.in)
		if c.wantErr {
			if err == nil {
				t.Errorf("Parse(%q) expected error, got %v", c.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("Parse(%q) error: %v", c.in, err)
			continue
		}
		if got != c.want {
			t.Errorf("Parse(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestCompare(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"1.33.13", "1.34.0", -1},
		{"1.34.13", "1.34.13", 0},
		{"1.34.14", "1.34.13", 1},
		{"1.34.13", "1.34.13-rc.1", 1},
		{"1.34.0-rc.1", "1.34.0-rc.2", -1},
	}
	for _, c := range cases {
		got := MustParse(c.a).Compare(MustParse(c.b))
		if got != c.want {
			t.Errorf("%s.Compare(%s) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}

func TestNewChain(t *testing.T) {
	current := MustParse("1.33.13")
	ok := [][]string{{"1.34.13"}, {"1.34.13", "1.35.11"}, {"1.33.14"}}
	for _, targets := range ok {
		var vs []Version
		for _, s := range targets {
			vs = append(vs, MustParse(s))
		}
		if _, err := NewChain(current, vs); err != nil {
			t.Errorf("NewChain(%v) unexpected error: %v", targets, err)
		}
	}

	bad := [][]string{
		{"1.35.0"},             // skips a minor
		{"1.34.13", "1.36.7"},  // gap inside the chain
		{"1.34.13", "1.34.14"}, // not increasing minors
		{"1.33.13"},            // not greater than current
	}
	for _, targets := range bad {
		var vs []Version
		for _, s := range targets {
			vs = append(vs, MustParse(s))
		}
		if _, err := NewChain(current, vs); err == nil {
			t.Errorf("NewChain(%v) expected error", targets)
		}
	}
}

func TestResolveStep(t *testing.T) {
	chain := Chain{MustParse("1.34.13"), MustParse("1.35.11")}
	step, err := chain.ResolveStep(MustParse("1.33.13"), MustParse("1.34.13"))
	if err != nil || step.Kind != StepMinor {
		t.Fatalf("minor step: %v %v", step, err)
	}
	step, err = chain.ResolveStep(MustParse("1.33.13"), MustParse("1.33.13"))
	if err == nil {
		t.Fatalf("same-version step must fail")
	}
	_ = step
	if _, err := chain.ResolveStep(MustParse("1.33.13"), MustParse("1.35.11")); err == nil {
		t.Fatalf("skipping a minor must fail")
	}
	patchChain := Chain{MustParse("1.33.14")}
	if st, err := patchChain.ResolveStep(MustParse("1.33.13"), MustParse("1.33.14")); err != nil || st.Kind != StepPatch {
		t.Fatalf("patch step failed: %v %v", st, err)
	}
}

func TestSkew(t *testing.T) {
	if err := CheckKubelet(MustParse("1.34.1"), MustParse("1.35.0")); err == nil {
		t.Error("kubelet newer than API server must fail")
	}
	if err := CheckKubelet(MustParse("1.34.1"), MustParse("1.30.1")); err == nil {
		t.Error("kubelet more than three minors behind must fail")
	}
	if err := CheckKubelet(MustParse("1.34.1"), MustParse("1.31.2")); err != nil {
		t.Errorf("three minors behind is allowed: %v", err)
	}
	if err := CheckHA([]Version{MustParse("1.33.1"), MustParse("1.35.0")}); err == nil {
		t.Error("HA skew of two minors must fail")
	}
	if err := CheckHA([]Version{MustParse("1.33.1"), MustParse("1.34.0")}); err != nil {
		t.Errorf("HA skew of one minor is allowed: %v", err)
	}
	if err := CheckKubectl(MustParse("1.31.0"), MustParse("1.33.0")); err == nil {
		t.Error("kubectl two minors behind must fail")
	}
}
