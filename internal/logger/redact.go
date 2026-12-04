package logger

import (
	"regexp"
	"strings"
)

const redacted = "***REDACTED***"

var redactPatterns = []*regexp.Regexp{
	// key=value / key: value pairs for sensitive keys
	regexp.MustCompile(`(?i)\b(token|password|passwd|secret|client-key-data|client-certificate-data|private[-_ ]?key)\b\s*[:=]\s*("?[^\s",]+"?)`),
	// bearer tokens
	regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+`),
	// PEM private key blocks
	regexp.MustCompile(`(?s)-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----`),
	// kubeconfig user blocks with inline credentials
	regexp.MustCompile(`(?i)(client-key-data|client-certificate-data|token):\s*[A-Za-z0-9+/=\s]+`),
}

// Redact removes likely secrets from a string before it is logged or printed.
func Redact(s string) string {
	for _, re := range redactPatterns {
		s = re.ReplaceAllString(s, redacted)
	}
	return s
}

// RedactKey reports whether an attribute key looks sensitive, in which case
// its value is dropped entirely.
func RedactKey(key string) bool {
	k := strings.ToLower(key)
	switch {
	case strings.Contains(k, "token"),
		strings.Contains(k, "password"),
		strings.Contains(k, "secret"),
		strings.Contains(k, "privatekey"),
		strings.Contains(k, "private_key"),
		strings.Contains(k, "clientkey"),
		strings.Contains(k, "client-key"):
		return true
	}
	return false
}
