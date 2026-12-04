// Package version implements Kubernetes-style semantic version parsing,
// upgrade chain validation and version skew policy checks.
package version

import (
	"fmt"
	"strconv"
	"strings"
)

// Version is a Kubernetes component version: MAJOR.MINOR.PATCH with an
// optional pre-release suffix (e.g. 1.34.0-rc.1).
type Version struct {
	Major int
	Minor int
	Patch int
	Pre   string
}

// Parse accepts "1.34.13", "v1.34.13" and "v1.34.0-rc.1".
func Parse(s string) (Version, error) {
	orig := s
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, "v")
	if s == "" {
		return Version{}, fmt.Errorf("empty version")
	}
	var pre string
	if i := strings.IndexByte(s, '-'); i >= 0 {
		pre = s[i+1:]
		s = s[:i]
		if pre == "" {
			return Version{}, fmt.Errorf("invalid version %q: empty pre-release", orig)
		}
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return Version{}, fmt.Errorf("invalid version %q: expected MAJOR.MINOR.PATCH", orig)
	}
	nums := make([]int, 3)
	for i, p := range parts {
		if p == "" {
			return Version{}, fmt.Errorf("invalid version %q: empty component", orig)
		}
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return Version{}, fmt.Errorf("invalid version %q: non-numeric component %q", orig, p)
		}
		nums[i] = n
	}
	if pre != "" && !validPre(pre) {
		return Version{}, fmt.Errorf("invalid version %q: bad pre-release %q", orig, pre)
	}
	return Version{Major: nums[0], Minor: nums[1], Patch: nums[2], Pre: pre}, nil
}

func validPre(pre string) bool {
	for _, r := range pre {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '.' || r == '-':
		default:
			return false
		}
	}
	return true
}

// MustParse panics on invalid input; for constants and tests only.
func MustParse(s string) Version {
	v, err := Parse(s)
	if err != nil {
		panic(err)
	}
	return v
}

func (v Version) String() string {
	s := fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch)
	if v.Pre != "" {
		s += "-" + v.Pre
	}
	return s
}

// Short renders the kubeadm-style "v1.34.13" form.
func (v Version) Short() string { return "v" + v.String() }

func (v Version) MinorString() string { return fmt.Sprintf("%d.%d", v.Major, v.Minor) }

func (v Version) IsZero() bool { return v == Version{} }

// Compare returns -1, 0 or 1.
func (v Version) Compare(o Version) int {
	if v.Major != o.Major {
		return cmpInt(v.Major, o.Major)
	}
	if v.Minor != o.Minor {
		return cmpInt(v.Minor, o.Minor)
	}
	if v.Patch != o.Patch {
		return cmpInt(v.Patch, o.Patch)
	}
	// A release is greater than any pre-release of the same base version.
	switch {
	case v.Pre == o.Pre:
		return 0
	case v.Pre == "":
		return 1
	case o.Pre == "":
		return -1
	case v.Pre < o.Pre:
		return -1
	default:
		return 1
	}
}

func cmpInt(a, b int) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func (v Version) Equal(o Version) bool { return v.Compare(o) == 0 }

// Before reports whether v < o.
func (v Version) Before(o Version) bool { return v.Compare(o) < 0 }

// MinorDiff returns the number of minor versions between v and o (o - v).
func (v Version) MinorDiff(o Version) int {
	return (o.Major-v.Major)*1000 + (o.Minor - v.Minor)
}

// SameMinor reports whether both versions share MAJOR.MINOR.
func (v Version) SameMinor(o Version) bool {
	return v.Major == o.Major && v.Minor == o.Minor
}
