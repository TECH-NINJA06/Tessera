// End-to-end check of the SDK against a running Tessera (dev mode); same environment
// as the TypeScript smoke test.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	tessera "tessera.dev/sdk/go"
)

func env(k string) string {
	v := os.Getenv(k)
	if v == "" {
		log.Fatalf("%s is not set", k)
	}
	return v
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	c := tessera.New(env("TESSERA_API_KEY"), env("TESSERA_BASE_URL"))

	var apiErr *tessera.Error
	if _, err := c.GetAsset(ctx, "00000000-0000-0000-0000-000000000000"); !errors.As(err, &apiErr) || apiErr.Status != 404 {
		log.Fatalf("expected a 404 problem, got %v", err)
	}
	conn, err := c.CreateConnection(ctx, tessera.Object{"name": "go-smoke", "provider": "fs", "path": env("TESSERA_FS_DIR")})
	if err != nil {
		log.Fatal(err)
	}
	if v, err := c.WaitUntilVerified(ctx, conn["id"].(string)); err != nil || v["state"] != "active" {
		log.Fatalf("connection: %v %v", v, err)
	}
	created, err := c.CreateAsset(ctx, tessera.Object{"connection_id": conn["id"], "path": env("TESSERA_SOURCE"), "storage_policy": "eager"})
	if err != nil {
		log.Fatal(err)
	}
	asset, err := c.WaitForAsset(ctx, created["id"].(string))
	if err != nil || asset["state"] != "committed" {
		log.Fatalf("asset: %v %v", asset, err)
	}
	key, err := c.CreateSigningKey(ctx)
	if err != nil {
		log.Fatal(err)
	}
	pb, err := c.CreatePlaybackID(ctx, tessera.Object{"asset_id": asset["id"], "policy": "signed"})
	if err != nil {
		log.Fatal(err)
	}
	token, err := tessera.SignViewerToken(key["private_key"].(string), key["id"].(string), pb["id"].(string), "v", 10*time.Minute)
	if err != nil {
		log.Fatal(err)
	}
	r, err := http.Get(fmt.Sprintf("%s/%s.m3u8?token=%s", env("TESSERA_EDGE_URL"), pb["id"], token))
	if err != nil {
		log.Fatal(err)
	}
	master, _ := io.ReadAll(r.Body)
	r.Body.Close()
	if r.StatusCode != 200 || !strings.HasPrefix(string(master), "#EXTM3U") {
		log.Fatalf("edge said %d: %s", r.StatusCode, master)
	}

	h := http.Header{}
	h.Set("webhook-id", env("WEBHOOK_ID"))
	h.Set("webhook-timestamp", env("WEBHOOK_TS"))
	h.Set("webhook-signature", env("WEBHOOK_SIG"))
	ts, _ := strconv.ParseInt(env("WEBHOOK_TS"), 10, 64)
	ev, err := tessera.VerifyWebhook(env("WEBHOOK_SECRET"), h, []byte(env("WEBHOOK_BODY")), 0, time.Unix(ts, 0))
	if err != nil || ev.Type != "asset.ready" {
		log.Fatalf("webhook: %v %v", ev, err)
	}
	if _, err := tessera.VerifyWebhook(env("WEBHOOK_SECRET"), h, []byte(env("WEBHOOK_BODY")+" "), 0, time.Unix(ts, 0)); err == nil {
		log.Fatal("a tampered webhook verified")
	}
	fmt.Printf("OK go asset=%s rungs=%v\n", asset["id"], asset["rungs_materialized"])
}
