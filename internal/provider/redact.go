package provider

import (
	"net/url"
	"regexp"
	"strings"
)

// Provider URLs carry credentials: user info, signed or SAS query strings and,
// for Cloudinary delivery, the path itself. Transport and parse errors quote
// them, and provider responses may echo them.
var (
	urlPattern = regexp.MustCompile(`(?i)\bhttps?://[^\s"'<>]+`)
	// secretParameter finds signed parameters quoted without their URL.
	secretParameter = regexp.MustCompile(`(?i)\b(sig|signature|x-amz-signature|x-amz-credential|x-amz-security-token|__cld_token__|api_key|api_secret|access_token|token)=[^&\s"'<>]+`)
)

const redacted = "REDACTED"

func redactSecrets(message string) string {
	message = urlPattern.ReplaceAllStringFunc(message, redactURL)
	return secretParameter.ReplaceAllString(message, "${1}="+redacted)
}

// redactURL keeps what helps to diagnose a failure: scheme, host and, where it
// is not itself a credential, the path.
func redactURL(raw string) string {
	parsed, err := url.Parse(raw)
	if err != nil {
		scheme, _, _ := strings.Cut(raw, "://")
		return scheme + "://" + redacted
	}
	parsed.User, parsed.Fragment, parsed.RawFragment = nil, "", ""
	if parsed.RawQuery != "" {
		parsed.RawQuery = redacted
	}
	if strings.EqualFold(parsed.Hostname(), "res.cloudinary.com") || strings.Contains(parsed.Path, "/s--") {
		parsed.Path, parsed.RawPath = "/"+redacted, ""
	}
	return parsed.String()
}

// redactedError replaces the text of an error and keeps its cause for errors.Is.
type redactedError struct {
	message string
	cause   error
}

func (e *redactedError) Error() string { return e.message }
func (e *redactedError) Unwrap() error { return e.cause }

func redactError(err error) error {
	if err == nil {
		return nil
	}
	if message := redactSecrets(err.Error()); message != err.Error() {
		return &redactedError{message, err}
	}
	return err
}
