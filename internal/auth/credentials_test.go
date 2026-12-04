package auth

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestVerifierAcceptsPPCenterViewerToken(t *testing.T) {
	const (
		appID      = "app1"
		streamName = "live1"
		secret     = "app-secret"
	)
	txTime := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 16)
	v := NewVerifier(StaticSource{AppID: appID, Secret: secret}, time.Minute)
	sum := md5.Sum([]byte(secret + appID + "/" + streamName + strings.ToUpper(txTime)))
	token := hex.EncodeToString(sum[:])

	if err := v.Verify(context.Background(), appID, streamName, txTime, token); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if err := v.Verify(context.Background(), appID, streamName, txTime, "deadbeef"); err == nil {
		t.Fatal("accepted a bad token")
	}
	if err := v.Verify(context.Background(), "other", streamName, txTime, token); err == nil {
		t.Fatal("accepted a token for another app")
	}
}

func TestVerifierViewerTokenFormatsAndExpiry(t *testing.T) {
	v := NewVerifier(StaticSource{AppID: "app1", Secret: "secret"}, time.Minute)
	expiry := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 16)
	for _, token := range []string{
		genTxSecretV1WithKeyID("default", "secret", "app1/live1", expiry),
		genLegacyTxSecretV1("secret", "app1/live1", expiry),
	} {
		if err := v.Verify(context.Background(), "app1", "live1", expiry, token); err != nil {
			t.Fatal(err)
		}
		if err := v.Verify(context.Background(), "app1", "live2", expiry, token); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("wrong stream: %v", err)
		}
	}
	expired := strconv.FormatInt(time.Now().Add(-time.Minute).Unix(), 16)
	token := genTxSecretV1WithKeyID("default", "secret", "app1/live1", expired)
	if err := v.Verify(context.Background(), "app1", "live1", expired, token); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("expired token: %v", err)
	}
}

func TestRotatedViewerTokens(t *testing.T) {
	const stream, expiry = "app1/live1", "6B49D200"
	previous := map[string]string{"OldKey": "old-secret", "default": "legacy"}
	for _, token := range []string{
		genTxSecretV1WithKeyID("CurrentKey", "new-secret", stream, expiry),
		genTxSecretV1WithKeyID("OldKey", "old-secret", stream, expiry),
		genLegacyTxSecretV1("legacy", stream, expiry),
		genTxSecretMD5("old-secret", stream, expiry),
	} {
		if !VerifyTxSecretKeys("CurrentKey", "new-secret", previous, stream, expiry, token) {
			t.Errorf("rejected token format %q", strings.SplitN(token, ".", 2)[0])
		}
	}
}

type delayedSource struct {
	started chan struct{}
	release chan struct{}
}

func (s delayedSource) Lookup(ctx context.Context, appID string) (*Credential, error) {
	s.started <- struct{}{}
	select {
	case <-s.release:
		return &Credential{AppID: appID, Secret: "secret"}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestVerifierLoadsCredentialsOffRequestPath(t *testing.T) {
	source := delayedSource{started: make(chan struct{}, 4), release: make(chan struct{})}
	v := NewVerifier(source, time.Minute)
	expiry := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 16)
	token := genTxSecretMD5("secret", "app1/live1", expiry)
	verify := func() error {
		return v.Verify(context.Background(), "app1", "live1", expiry, token)
	}
	if err := verify(); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("cold cache: %v", err)
	}
	<-source.started
	for i := 0; i < 10; i++ {
		if err := verify(); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("lookup still in progress: %v", err)
		}
	}
	close(source.release)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if verify() == nil {
			if len(source.started) != 0 {
				t.Fatal("concurrent misses started duplicate lookups")
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("background lookup did not populate the cache")
}
