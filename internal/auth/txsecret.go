package auth

import (
	"crypto/hmac"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// VerifyTxSecretKeys mirrors ppcenter's viewer-token verification so ppstat
// can accept the same appId/streamName/txTime/txSecret tuple pplayer already
// sends to /v1/play/session/*. Copying the small pure function keeps ppstat
// independent of ppcenter's Go packages; keep the wire format in sync.
func VerifyTxSecretKeys(activeKeyID, activeSecret string, previous map[string]string, streamID, txTime, supplied string) bool {
	if activeKeyID == "" {
		activeKeyID = "default"
	}
	supplied = strings.TrimSpace(supplied)
	secretForKeyID := func(keyID string) (string, string, bool) {
		if active := normalizeTxSecretKeyID(activeKeyID); strings.EqualFold(active, keyID) {
			return active, activeSecret, true
		}
		if secret, ok := previous[keyID]; ok {
			return keyID, secret, true
		}
		for previousID, secret := range previous {
			if strings.EqualFold(previousID, keyID) {
				return previousID, secret, true
			}
		}
		return "", "", false
	}

	if strings.HasPrefix(strings.ToLower(supplied), "v1.") {
		parts := strings.Split(supplied, ".")
		if len(parts) == 3 {
			keyID, secret, ok := secretForKeyID(parts[1])
			if !ok {
				return false
			}
			return constantTimeEqualFold(genTxSecretV1WithKeyID(keyID, secret, streamID, txTime), supplied)
		}
		if len(parts) == 2 {
			_, secret, ok := secretForKeyID("default")
			if !ok {
				return false
			}
			return constantTimeEqualFold(genLegacyTxSecretV1(secret, streamID, txTime), supplied)
		}
		return false
	}

	if constantTimeEqualFold(genTxSecretMD5(activeSecret, streamID, txTime), supplied) {
		return true
	}
	for _, secret := range previous {
		if constantTimeEqualFold(genTxSecretMD5(secret, streamID, txTime), supplied) {
			return true
		}
	}
	return false
}

func genTxSecretMD5(key, streamID, txTime string) string {
	sum := md5.Sum([]byte(key + streamID + strings.ToUpper(txTime)))
	return hex.EncodeToString(sum[:])
}

func genTxSecretV1WithKeyID(keyID, key, streamID, txTime string) string {
	keyID = normalizeTxSecretKeyID(keyID)
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte(keyID))
	mac.Write([]byte(":"))
	mac.Write([]byte(strings.Trim(streamID, "/")))
	mac.Write([]byte(":"))
	mac.Write([]byte(strings.ToUpper(txTime)))
	return "v1." + keyID + "." + hex.EncodeToString(mac.Sum(nil))
}

func genLegacyTxSecretV1(key, streamID, txTime string) string {
	mac := hmac.New(sha256.New, []byte(key))
	mac.Write([]byte(strings.Trim(streamID, "/")))
	mac.Write([]byte(":"))
	mac.Write([]byte(strings.ToUpper(txTime)))
	return "v1." + hex.EncodeToString(mac.Sum(nil))
}

func constantTimeEqualFold(a, b string) bool {
	return hmac.Equal([]byte(strings.ToLower(a)), []byte(strings.ToLower(b)))
}

func normalizeTxSecretKeyID(keyID string) string {
	keyID = strings.TrimSpace(keyID)
	if keyID == "" || strings.Contains(keyID, ".") || strings.Contains(keyID, ":") {
		return "default"
	}
	return keyID
}
