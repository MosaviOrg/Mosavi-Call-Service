package log

import (
	"errors"
	"net/url"
	"regexp"

	"github.com/lib/pq"
)

// SafeErr returns the text of err for a log line without the details that driver and network errors carry:
//
//   - a PostgreSQL error (lib/pq) keeps only its SQLSTATE: server messages can name the database user and the database;
//   - a URL that cannot be parsed gives a fixed text: net/url quotes the whole URL, and a connection URL carries the
//     database password;
//   - a failed HTTP call drops the URL (it can carry an API key in its query string);
//   - anything else goes through Scrub (URL credentials, paths and queries, connection key=value pairs, IP addresses).
//
// Use it whenever an error from the database, Redis, a relay or an HTTP call is logged.
func SafeErr(err error) string {
	if err == nil {
		return "<nil>"
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return "pq: SQLSTATE " + string(pqErr.Code) + " (" + pqErr.Code.Name() + ")"
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		if urlErr.Op == "parse" {
			return "cannot parse a URL (check the configured address and credentials)"
		}
		if urlErr.Err != nil {
			return urlErr.Op + ": " + Scrub(urlErr.Err.Error())
		}
	}
	return Scrub(err.Error())
}

var (
	// scheme://[userinfo@]host[/path][?query][#fragment]: keep scheme and host. The userinfo match is greedy (up to the
	// last "@" of the token) so that a password containing "/" or "@" is removed as a whole.
	urlPattern = regexp.MustCompile(`\b([a-zA-Z][a-zA-Z0-9+.\-]*://)(?:[^\s"'<>]*@)?([^/\s"'?#<>]*)[^\s"'<>]*`)
	// key=value pairs of connection strings and query strings
	kvPattern = regexp.MustCompile(`(?i)\b(user|password|passwd|pwd|sslpassword|database|dbname|host|hostaddr|token|secret|api_key|apikey)=('[^']*'|"[^"]*"|[^\s,;&]+)`)
	// PostgreSQL server messages: user "x", role "x", database "x"
	quotedNamePattern = regexp.MustCompile(`(?i)\b(user|role|database)\s+"[^"]*"`)
	// IPv4 address with an optional port
	ipv4Pattern = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b`)
	// bracketed IPv6 address with an optional port, and bare IPv6 addresses with 8 groups or a "::"
	ipv6Pattern = regexp.MustCompile(`\[[0-9a-fA-F:.]+(?:%[0-9a-zA-Z]+)?\](?::\d+)?|\b(?:[0-9a-fA-F]{1,4}:){7}[0-9a-fA-F]{1,4}\b|(?:[0-9a-fA-F]{1,4})?::(?:[0-9a-fA-F]{1,4}:){0,6}[0-9a-fA-F]{1,4}\b`)
)

// Scrub removes connection details from a message: URL credentials, paths and query strings, connection key=value
// pairs (user, password, database, host, token, secret, api key), quoted user / role / database names and IP addresses.
// Use it for error text that has already lost its type (an error message stored in a string).
func Scrub(s string) string {
	s = urlPattern.ReplaceAllString(s, "$1$2")
	s = kvPattern.ReplaceAllString(s, "$1=<masked>")
	s = quotedNamePattern.ReplaceAllString(s, `$1 "<masked>"`)
	s = ipv6Pattern.ReplaceAllString(s, "<addr>")
	s = ipv4Pattern.ReplaceAllString(s, "<addr>")
	return s
}

// Clip bounds text that comes from another service (an error message of a remote API) before it is logged: at most
// max bytes, scrubbed.
func Clip(s string, max int) string {
	if len(s) > max {
		s = s[:max] + "..."
	}
	return Scrub(s)
}
