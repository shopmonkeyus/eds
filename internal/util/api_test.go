package util

import (
	"testing"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
)

func TestGetAPIURLFromJWT(t *testing.T) {
	url, err := GetAPIURLFromJWT("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJhdWQiOiJhcGkiLCJjaWQiOiI2Mjg3YTQxNTRkMWE3MmNjNWNlMDkxYmIiLCJpZCI6IjYyODdhNDA0NGQxYTcyM2IxMGUwOTFiOSIsImxpZCI6IjYyODdhNDA0NGQxYTcyM2IxMGVmZjFiMCIsIm9uIjo2LCJyaWQiOiJ1dzEiLCJzYWQiOjAsInNpZCI6IjM2MjczMzYwZWZkMDA1ZjgiLCJpc3MiOiJodHRwOi8vbG9jYWxob3N0OjMxMDEiLCJpYXQiOjE3MjI0ODY4MzJ9.5fPgQJFBuZWBCaXsPN7uKXKsamfkxP5ssEBI3EECEv0")
	assert.NoError(t, err)
	assert.Equal(t, "http://localhost:3101", url)
}

func tokenWithIssuer(t *testing.T, issuer string) string {
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.RegisteredClaims{Issuer: issuer}).SignedString([]byte("test"))
	assert.NoError(t, err)
	return token
}

func TestGetAPIURLFromJWTKnownIssuers(t *testing.T) {
	for issuer, expected := range map[string]string{
		"https://api.shopmonkey.cloud":         "https://api.shopmonkey.cloud",
		"https://sandbox-api.shopmonkey.cloud": "https://sandbox-api.shopmonkey.cloud",
		"https://edge-api.shopmonkey.cloud":    "https://edge-api.shopmonkey.cloud",
		"https://shopmonkey.io":                "https://api.shopmonkey.cloud",
	} {
		url, err := GetAPIURLFromJWT(tokenWithIssuer(t, issuer))
		assert.NoError(t, err)
		assert.Equal(t, expected, url)
	}
}

func TestGetAPIURLFromJWTUnknownIssuer(t *testing.T) {
	for _, issuer := range []string{"https://example.com", "https://api.shopmonkey.cloud/", ""} {
		_, err := GetAPIURLFromJWT(tokenWithIssuer(t, issuer))
		assert.Error(t, err, issuer)
	}
}
