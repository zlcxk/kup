package version

import (
	"fmt"
	"strings"
)

// StepKind describes a single allowed upgrade hop.
type StepKind string

const (
	StepPatch StepKind = "patch"
	StepMinor StepKind = "minor"
)

// Step is one upgrade step from -> to.
type Step struct {
	From Version
	To   Version
	Kind StepKind
}

// Chain is the configured list of target versions. It must be strictly
// increasing and its minor versions must be contiguous.
type Chain []Version

// NewChain validates targets against the current version.
//
// Rules:
//   - targets strictly increase;
//   - consecutive targets differ by exactly one minor;
//   - the first target is at most one minor ahead of current (same-minor
//     patch upgrades included);
//   - the first same-minor target must have a greater patch than current.
func NewChain(current Version, targets []Version) (Chain, error) {
	if len(targets) == 0 {
		return nil, fmt.Errorf("upgrade version chain is empty")
	}
	for i, t := range targets {
		if !t.SameMinor(current) && current.MinorDiff(t) > 1 && i == 0 {
			return nil, fmt.Errorf("first target %s is more than one minor ahead of current %s (minor upgrades must be sequential)", t, current)
		}
		if i > 0 {
			prev := targets[i-1]
			if !t.After(prev) {
				return nil, fmt.Errorf("upgrade versions must strictly increase: %s is not after %s", t, prev)
			}
			if prev.MinorDiff(t) != 1 || t.Major != prev.Major {
				return nil, fmt.Errorf("upgrade versions must be contiguous minors: %s -> %s", prev, t)
			}
		}
	}
	if targets[0].SameMinor(current) && targets[0].Compare(current) <= 0 {
		return nil, fmt.Errorf("target %s must be greater than current %s", targets[0], current)
	}
	if targets[0].Major != current.Major && targets[0].Minor != 0 {
		return nil, fmt.Errorf("unsupported major upgrade: %s -> %s", current, targets[0])
	}
	return Chain(targets), nil
}

// After is a small helper to keep NewChain readable.
func (v Version) After(o Version) bool { return v.Compare(o) > 0 }

// Contains reports whether target is one of the configured chain entries.
func (c Chain) Contains(target Version) bool {
	for _, v := range c {
		if v.Equal(target) {
			return true
		}
	}
	return false
}

// ResolveStep returns the single allowed hop from current to target.
func (c Chain) ResolveStep(current, target Version) (Step, error) {
	if !c.Contains(target) {
		return Step{}, fmt.Errorf("target %s is not part of the configured upgrade chain (%s)", target, c.String())
	}
	if target.Compare(current) <= 0 {
		return Step{}, fmt.Errorf("target %s is not greater than current %s; downgrades are not supported", target, current)
	}
	if target.SameMinor(current) {
		return Step{From: current, To: target, Kind: StepPatch}, nil
	}
	if target.Major == current.Major && target.Minor == current.Minor+1 {
		return Step{From: current, To: target, Kind: StepMinor}, nil
	}
	return Step{}, fmt.Errorf("cannot upgrade from %s to %s in one step; must pass through every minor version (e.g. %d.%d)", current, target, current.Major, current.Minor+1)
}

func (c Chain) String() string {
	parts := make([]string, len(c))
	for i, v := range c {
		parts[i] = v.String()
	}
	return strings.Join(parts, ", ")
}
