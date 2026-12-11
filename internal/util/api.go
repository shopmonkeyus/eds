package util

import (
	"fmt"

	jwt "github.com/golang-jwt/jwt/v5"
	"github.com/shopmonkeyus/eds/internal/api"
)

// GetAPIURLFromJWT extracts the API URL from a JWT token
func GetAPIURLFromJWT(jwtString string) (string, error) {
	p := jwt.NewParser(jwt.WithoutClaimsValidation())
	var claims jwt.RegisteredClaims
	tokens, _, err := p.ParseUnverified(jwtString, &claims)
	if err != nil {
		return "", fmt.Errorf("failed to parse jwt: %w", err)
	}
	iss, err := tokens.Claims.GetIssuer()
	if err != nil {
		return "", fmt.Errorf("failed to get issuer from jwt: %w", err)
	}
	if iss == "https://shopmonkey.io" {
		// support for legacy tokens
		iss = "https://api.shopmonkey.cloud"
	}
	// the signature can't be verified here, so only trust issuers that are our own APIs, which verify it
	if !api.IsKnownAPIURL(iss) {
		return "", fmt.Errorf("unknown issuer %q in jwt, use --api-url to set the API url", iss)
	}
	return iss, nil
}
