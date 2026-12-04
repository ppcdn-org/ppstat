package auth

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"strings"
	"testing"
	"time"
)

func TestVerifierAcceptsPPCenterViewerToken(t *testing.T) {
	const (
		appID      = "app1"
		streamName = "live1"
		secret     = "app-secret"
		txTime     = "6B49D200"
	)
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
