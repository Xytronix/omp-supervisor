package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type cloudHTTP struct {
	vendor      string
	baseURL     string
	http        *http.Client
	headers     func(ctx context.Context) (http.Header, error)
	sleep       func(context.Context, time.Duration) error
	maxAttempts int
	maxWait     time.Duration
	reauth      func(ctx context.Context) error
	login       *ompLogin
}

const cloudMaxBody = 32 << 20

func newCloudHTTP(vendor, baseURL string, headers func(ctx context.Context) (http.Header, error)) *cloudHTTP {
	return &cloudHTTP{
		vendor:      vendor,
		baseURL:     strings.TrimRight(baseURL, "/"),
		http:        &http.Client{Timeout: 60 * time.Second},
		headers:     headers,
		sleep:       sleepCtx,
		maxAttempts: 4,
		maxWait:     60 * time.Second,
	}
}

type cloudAPIError struct {
	Vendor  string
	Method  string
	Path    string
	Status  int
	Code    string
	Message string
}

func (e *cloudAPIError) Error() string {
	msg := e.Message
	if e.Code != "" && !strings.Contains(msg, e.Code) {
		msg = strings.TrimSpace(e.Code + ": " + msg)
	}
	if msg == "" {
		msg = http.StatusText(e.Status)
	}
	return fmt.Sprintf("%s: %s %s returned %d: %s", e.Vendor, e.Method, e.Path, e.Status, msg)
}

func cloudStatusIs(err error, codes ...int) bool {
	var apiErr *cloudAPIError
	if !errors.As(err, &apiErr) {
		return false
	}
	for _, c := range codes {
		if apiErr.Status == c {
			return true
		}
	}
	return false
}

func cloudErrorCode(err error) string {
	var apiErr *cloudAPIError
	if errors.As(err, &apiErr) {
		return apiErr.Code
	}
	return ""
}

func parseCloudError(body []byte) (code, message string) {
	var v map[string]any
	if json.Unmarshal(body, &v) != nil {
		return "", boundedMetadata(strings.TrimSpace(string(body)), 300)
	}
	str := func(m map[string]any, k string) string {
		s, _ := m[k].(string)
		return s
	}
	switch e := v["error"].(type) {
	case map[string]any:
		code = firstNonEmpty(str(e, "code"), str(e, "type"))
		message = str(e, "message")
	case string:
		message = e
	}
	if message == "" {
		message = firstNonEmpty(str(v, "message"), str(v, "detail"))
	}
	if code == "" {
		code = str(v, "code")
	}
	if d, ok := v["detail"].(map[string]any); ok && message == "" {
		message = str(d, "message")
		code = firstNonEmpty(code, str(d, "code"))
	}
	return code, boundedMetadata(message, 300)
}

func (c *cloudHTTP) do(ctx context.Context, method, path string, query url.Values, body any, out any) error {
	_, err := c.doStatus(ctx, method, path, query, body, out)
	return err
}

func (c *cloudHTTP) doStatus(ctx context.Context, method, path string, query url.Values, body any, out any) (int, error) {
	target := c.baseURL + path
	if len(query) > 0 {
		sep := "?"
		if strings.Contains(target, "?") {
			sep = "&"
		}
		target += sep + query.Encode()
	}
	var payload []byte
	if body != nil {
		var err error
		if payload, err = json.Marshal(body); err != nil {
			return 0, fmt.Errorf("%s: encode request: %w", c.vendor, err)
		}
	}
	attempts := c.maxAttempts
	if attempts < 1 {
		attempts = 1
	}
	reauthed := false
	for attempt := 1; ; attempt++ {
		headers, err := c.headers(ctx)
		if err != nil {
			return 0, err
		}
		var reader io.Reader
		if payload != nil {
			reader = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, method, target, reader)
		if err != nil {
			return 0, err
		}
		for k, vs := range headers {
			for _, v := range vs {
				req.Header.Add(k, v)
			}
		}
		if payload != nil && req.Header.Get("Content-Type") == "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if req.Header.Get("Accept") == "" {
			req.Header.Set("Accept", "application/json")
		}
		resp, err := c.http.Do(req)
		if err != nil {
			if ctx.Err() != nil || method != http.MethodGet || attempt >= attempts {
				return 0, fmt.Errorf("%s: %s %s: %w", c.vendor, method, path, err)
			}
			if werr := c.sleep(ctx, c.backoff(attempt, 0)); werr != nil {
				return 0, werr
			}
			continue
		}
		data, rerr := io.ReadAll(io.LimitReader(resp.Body, cloudMaxBody))
		resp.Body.Close()
		if rerr != nil {
			return 0, fmt.Errorf("%s: %s %s: read response: %w", c.vendor, method, path, rerr)
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if out != nil && len(bytes.TrimSpace(data)) > 0 {
				if err := json.Unmarshal(data, out); err != nil {
					return resp.StatusCode, fmt.Errorf("%s: %s %s: decode response: %w", c.vendor, method, path, err)
				}
			}
			return resp.StatusCode, nil
		}
		if resp.StatusCode == http.StatusUnauthorized && c.reauth != nil && !reauthed {
			reauthed = true
			if c.reauth(ctx) == nil {
				attempt--
				continue
			}
		}
		retry := resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode >= 500 && method == http.MethodGet)
		if retry && attempt < attempts {
			wait := c.backoff(attempt, parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()))
			if werr := c.sleep(ctx, wait); werr != nil {
				return 0, werr
			}
			continue
		}
		code, msg := parseCloudError(data)
		return resp.StatusCode, &cloudAPIError{Vendor: c.vendor, Method: method, Path: path, Status: resp.StatusCode, Code: code, Message: msg}
	}
}

func (c *cloudHTTP) backoff(attempt int, retryAfter time.Duration) time.Duration {
	wait := retryAfter
	if wait <= 0 {
		wait = time.Duration(1<<uint(attempt-1)) * time.Second
	}
	if c.maxWait > 0 && wait > c.maxWait {
		wait = c.maxWait
	}
	return wait
}

type cloudKeySource struct {
	envName  string
	fileName string
}

func (k cloudKeySource) configured() bool {
	return (k.envName != "" && strings.TrimSpace(os.Getenv(k.envName)) != "") || k.fileName != ""
}

func (k cloudKeySource) key() (string, error) {
	if k.envName != "" {
		if v := strings.TrimSpace(os.Getenv(k.envName)); v != "" {
			return v, nil
		}
	}
	if k.fileName != "" {
		data, err := os.ReadFile(k.fileName)
		if err != nil {
			return "", fmt.Errorf("read key file: %w", err)
		}
		if v := strings.TrimSpace(string(data)); v != "" {
			return v, nil
		}
		return "", fmt.Errorf("key file %s is empty", k.fileName)
	}
	return "", fmt.Errorf("no key: set %s", k.envName)
}

func cloudOption(args map[string]any, key string) (any, bool) {
	if opts, ok := args["options"].(map[string]any); ok {
		if v, ok := opts[key]; ok && v != nil {
			return v, true
		}
	}
	v, ok := args[key]
	return v, ok && v != nil
}

func cloudString(args map[string]any, key string) string {
	v, ok := cloudOption(args, key)
	if !ok {
		return ""
	}
	switch t := v.(type) {
	case string:
		return strings.TrimSpace(t)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	}
	return ""
}

func cloudBool(args map[string]any, key string) (value, set bool, err error) {
	v, ok := cloudOption(args, key)
	if !ok {
		return false, false, nil
	}
	switch t := v.(type) {
	case bool:
		return t, true, nil
	case string:
		b, perr := strconv.ParseBool(strings.TrimSpace(t))
		if perr != nil {
			return false, false, fmt.Errorf("option %s must be true or false", key)
		}
		return b, true, nil
	}
	return false, false, fmt.Errorf("option %s must be true or false", key)
}

func cloudInt(args map[string]any, key string) (int, bool, error) {
	v, ok := cloudOption(args, key)
	if !ok {
		return 0, false, nil
	}
	switch t := v.(type) {
	case float64:
		if t != float64(int(t)) {
			return 0, false, fmt.Errorf("option %s must be an integer", key)
		}
		return int(t), true, nil
	case int:
		return t, true, nil
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(t))
		if err != nil {
			return 0, false, fmt.Errorf("option %s must be an integer", key)
		}
		return n, true, nil
	}
	return 0, false, fmt.Errorf("option %s must be an integer", key)
}

func cloudSetting(options map[string]any, key, env string) string {
	if v, ok := options[key]; ok {
		switch t := v.(type) {
		case string:
			if s := strings.TrimSpace(t); s != "" {
				return s
			}
		case float64:
			return strconv.FormatFloat(t, 'f', -1, 64)
		case bool:
			return strconv.FormatBool(t)
		}
	}
	if env != "" {
		return strings.TrimSpace(os.Getenv(env))
	}
	return ""
}

func cloudPollInterval(options map[string]any, env string, def time.Duration) (time.Duration, error) {
	v := cloudSetting(options, "poll_interval", env)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < time.Second {
		return 0, fmt.Errorf("poll_interval %q must be a duration of at least 1s", v)
	}
	return d, nil
}

func cloudFilter(items []map[string]any, query string, limit int) []map[string]any {
	query = strings.ToLower(strings.TrimSpace(query))
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		if query != "" {
			raw, _ := json.Marshal(item)
			if !strings.Contains(strings.ToLower(string(raw)), query) {
				continue
			}
		}
		out = append(out, item)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

func cloudLimit(args map[string]any, def, max int) int {
	limit := getIntArg(args, "limit", def)
	if limit <= 0 || limit > max {
		return def
	}
	return limit
}

func cloudTime(v any) time.Time {
	switch t := v.(type) {
	case string:
		if ts, err := time.Parse(time.RFC3339Nano, t); err == nil {
			return ts.UTC()
		}
	case float64:
		if t > 1e12 {
			return time.UnixMilli(int64(t)).UTC()
		}
		sec := int64(t)
		return time.Unix(sec, int64((t-float64(sec))*1e9)).UTC()
	}
	return time.Time{}
}
