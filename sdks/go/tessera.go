// Package tessera is the Tessera server SDK for Go: the REST API, viewer tokens for signed playback IDs (Ed25519
// JWS), and Standard Webhooks verification. Standard library only.
package tessera

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Object is an API object as decoded JSON.
type Object = map[string]any

// Error is an RFC 9457 problem returned by the API.
type Error struct {
	Status int
	Code   string `json:"code"`
	Title  string `json:"title"`
	Detail string `json:"detail"`
	Errors []struct {
		Field   string `json:"field"`
		Message string `json:"message"`
	} `json:"errors"`
}

func (e *Error) Error() string {
	d := e.Detail
	if d == "" {
		d = e.Title
	}
	return fmt.Sprintf("%s: %s", e.Code, d)
}

// Client calls the Tessera REST API.
type Client struct {
	APIKey  string
	BaseURL string
	HTTP    *http.Client
}

// New returns a client for baseURL ("" means http://127.0.0.1:8080).
func New(apiKey, baseURL string) *Client {
	if baseURL == "" {
		baseURL = "http://127.0.0.1:8080"
	}
	return &Client{
		APIKey:  strings.TrimSpace(strings.TrimPrefix(apiKey, "Bearer ")),
		BaseURL: strings.TrimRight(baseURL, "/"),
		HTTP:    &http.Client{Timeout: 60 * time.Second},
	}
}

func newIdempotencyKey() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// Do makes any API call. POSTs carry an Idempotency-Key, so a retried call is safe.
func (c *Client) Do(ctx context.Context, method, path string, body any) (Object, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, rd)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.APIKey)
	req.Header.Set("User-Agent", "tessera-go/0.1")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if method == http.MethodPost {
		req.Header.Set("Idempotency-Key", newIdempotencyKey())
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		e := &Error{Status: resp.StatusCode, Code: fmt.Sprintf("http.%d", resp.StatusCode)}
		_ = json.Unmarshal(raw, e)
		return nil, e
	}
	out := Object{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (c *Client) CreateConnection(ctx context.Context, body Object) (Object, error) {
	return c.Do(ctx, http.MethodPost, "/v1/connections", body)
}
func (c *Client) GetConnection(ctx context.Context, id string) (Object, error) {
	return c.Do(ctx, http.MethodGet, "/v1/connections/"+id, nil)
}

// WaitUntilVerified polls until the connection's conformance check has finished.
func (c *Client) WaitUntilVerified(ctx context.Context, id string) (Object, error) {
	for {
		o, err := c.GetConnection(ctx, id)
		if err != nil || o["state"] != "verifying" {
			return o, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// CreateAsset registers a source: {"connection_id", "path"} or {"connection_id", "drive_file_id"}.
func (c *Client) CreateAsset(ctx context.Context, body Object) (Object, error) {
	return c.Do(ctx, http.MethodPost, "/v1/assets", body)
}
func (c *Client) GetAsset(ctx context.Context, id string) (Object, error) {
	return c.Do(ctx, http.MethodGet, "/v1/assets/"+id, nil)
}
func (c *Client) DeleteAsset(ctx context.Context, id string) (Object, error) {
	return c.Do(ctx, http.MethodDelete, "/v1/assets/"+id, nil)
}
func (c *Client) AddRungs(ctx context.Context, id string, rungs []string) (Object, error) {
	return c.Do(ctx, http.MethodPost, "/v1/assets/"+id+"/rungs", Object{"rungs": rungs})
}

// WaitForAsset polls until the asset is committed or failed (or ctx ends).
func (c *Client) WaitForAsset(ctx context.Context, id string) (Object, error) {
	for {
		a, err := c.GetAsset(ctx, id)
		if err != nil {
			return nil, err
		}
		if s := a["state"]; s == "committed" || s == "failed" {
			return a, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func (c *Client) CreatePlaybackID(ctx context.Context, body Object) (Object, error) {
	return c.Do(ctx, http.MethodPost, "/v1/playback-ids", body)
}

// DeviceURL returns playback URLs with a short-lived device token for TVs and casting receivers; params: ttl, device.
func (c *Client) DeviceURL(ctx context.Context, playbackID string, params url.Values) (Object, error) {
	q := ""
	if len(params) > 0 {
		q = "?" + params.Encode()
	}
	return c.Do(ctx, http.MethodGet, "/v1/playback-ids/"+url.PathEscape(playbackID)+"/device-url"+q, nil)
}

// CreateClip saves a clip of an asset: start_s and end_s, or query (the best search hit); no media is written.
func (c *Client) CreateClip(ctx context.Context, assetID string, body Object) (Object, error) {
	return c.Do(ctx, http.MethodPost, "/v1/assets/"+url.PathEscape(assetID)+"/clips", body)
}

// ListClips lists saved clips; params: asset_id, cursor, limit.
func (c *Client) ListClips(ctx context.Context, params url.Values) (Object, error) {
	q := ""
	if len(params) > 0 {
		q = "?" + params.Encode()
	}
	return c.Do(ctx, http.MethodGet, "/v1/clips"+q, nil)
}
func (c *Client) GetClip(ctx context.Context, id string) (Object, error) {
	return c.Do(ctx, http.MethodGet, "/v1/clips/"+url.PathEscape(id), nil)
}
func (c *Client) DeleteClip(ctx context.Context, id string) (Object, error) {
	return c.Do(ctx, http.MethodDelete, "/v1/clips/"+url.PathEscape(id), nil)
}

// CreateSigningKey returns the private key once; keep it on your server.
func (c *Client) CreateSigningKey(ctx context.Context) (Object, error) {
	return c.Do(ctx, http.MethodPost, "/v1/signing-keys", nil)
}
func (c *Client) CreateWatchFolder(ctx context.Context, body Object) (Object, error) {
	return c.Do(ctx, http.MethodPost, "/v1/watch-folders", body)
}

// CreateWebhookEndpoint returns the whsec_ secret once.
func (c *Client) CreateWebhookEndpoint(ctx context.Context, url string, eventTypes []string) (Object, error) {
	return c.Do(ctx, http.MethodPost, "/v1/webhook-endpoints", Object{"url": url, "event_types": eventTypes})
}
func (c *Client) WebhookDeliveries(ctx context.Context, state string) (Object, error) {
	q := ""
	if state != "" {
		q = "?state=" + state
	}
	return c.Do(ctx, http.MethodGet, "/v1/webhook-deliveries"+q, nil)
}
func (c *Client) Views(ctx context.Context, query string) (Object, error) {
	return c.Do(ctx, http.MethodGet, "/v1/analytics/views"+query, nil)
}

// AnalyticsViews returns QoE totals and breakdowns; params: asset_id, from, to,
// device, country, cdn, group_by, source, limit.
func (c *Client) AnalyticsViews(ctx context.Context, params url.Values) (Object, error) {
	return c.Do(ctx, http.MethodGet, "/v1/analytics/views"+encodeQuery(params), nil)
}

// AnalyticsExport streams raw rows for a warehouse; params: table (sessions, beacons, cmcd), format (ndjson, csv,
// parquet), from, to, asset_id (at most 31 days per call). The caller closes the reader.
func (c *Client) AnalyticsExport(ctx context.Context, params url.Values) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v1/analytics/export"+encodeQuery(params), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.APIKey)
	req.Header.Set("User-Agent", "tessera-go/0.1")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		e := &Error{Status: resp.StatusCode, Code: fmt.Sprintf("http.%d", resp.StatusCode)}
		_ = json.Unmarshal(raw, e)
		return nil, e
	}
	return resp.Body, nil
}

func encodeQuery(params url.Values) string {
	if len(params) == 0 {
		return ""
	}
	return "?" + params.Encode()
}

var b64url = base64.RawURLEncoding

// SignViewerToken makes a viewer token for a signed playback ID (append ?token= to the HLS or DASH URL). privateKey
// is the seed from CreateSigningKey; audience is "v" (video) or "t" (thumbnails).
func SignViewerToken(privateKey, keyID, playbackID, audience string, ttl time.Duration) (string, error) {
	seed, err := b64url.DecodeString(privateKey)
	if err != nil || len(seed) != ed25519.SeedSize {
		return "", errors.New("privateKey must be the 32-byte seed (base64url)")
	}
	if audience == "" {
		audience = "v"
	}
	header, _ := json.Marshal(map[string]string{"alg": "EdDSA", "typ": "JWT", "kid": keyID})
	claims, _ := json.Marshal(map[string]any{"sub": playbackID, "aud": audience, "exp": time.Now().Add(ttl).Unix()})
	input := b64url.EncodeToString(header) + "." + b64url.EncodeToString(claims)
	sig := ed25519.Sign(ed25519.NewKeyFromSeed(seed), []byte(input))
	return input + "." + b64url.EncodeToString(sig), nil
}

// WebhookEvent is the payload of a Tessera webhook.
type WebhookEvent struct {
	Type      string `json:"type"`
	Timestamp string `json:"timestamp"`
	Data      Object `json:"data"`
}

// ErrWebhookSignature is returned for a webhook that does not verify.
var ErrWebhookSignature = errors.New("tessera: webhook signature does not verify")

// VerifyWebhook checks a Standard Webhooks signature (headers webhook-id,
// webhook-timestamp, webhook-signature) over the raw body and decodes the event.
func VerifyWebhook(secret string, header http.Header, body []byte, tolerance time.Duration, now time.Time) (*WebhookEvent, error) {
	id, ts, sigs := header.Get("webhook-id"), header.Get("webhook-timestamp"), header.Get("webhook-signature")
	if id == "" || ts == "" || sigs == "" {
		return nil, ErrWebhookSignature
	}
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return nil, ErrWebhookSignature
	}
	if tolerance == 0 {
		tolerance = 5 * time.Minute
	}
	if d := now.Sub(time.Unix(sec, 0)); d > tolerance || d < -tolerance {
		return nil, fmt.Errorf("%w: timestamp outside tolerance", ErrWebhookSignature)
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(secret, "whsec_"))
	if err != nil {
		return nil, errors.New("tessera: malformed webhook secret")
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(id + "." + ts + "."))
	mac.Write(body)
	want := mac.Sum(nil)
	for _, s := range strings.Split(sigs, " ") {
		version, value, ok := strings.Cut(s, ",")
		if !ok || version != "v1" {
			continue
		}
		got, err := base64.StdEncoding.DecodeString(value)
		if err == nil && subtle.ConstantTimeCompare(got, want) == 1 {
			var ev WebhookEvent
			if err := json.Unmarshal(body, &ev); err != nil {
				return nil, err
			}
			return &ev, nil
		}
	}
	return nil, ErrWebhookSignature
}
