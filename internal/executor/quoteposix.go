package executor

import "strings"

// QuotePOSIX quotes a single argument for /bin/sh. Arguments containing only
// safe characters are returned unchanged; everything else is single-quoted
// with embedded single quotes escaped as '\”.
func QuotePOSIX(s string) string {
	if s == "" {
		return "''"
	}
	if isSafeArg(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func isSafeArg(s string) bool {
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '_', r == '@', r == '%', r == '+', r == '=', r == ':',
			r == ',', r == '.', r == '/', r == '-':
		default:
			return false
		}
	}
	return true
}

// JoinPOSIX quotes and joins an argv into a remote shell command.
func JoinPOSIX(argv []string) string {
	parts := make([]string, len(argv))
	for i, a := range argv {
		parts[i] = QuotePOSIX(a)
	}
	return strings.Join(parts, " ")
}
