/*
 * Copyright 2026 InfAI (CC SES)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package jwt

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	golangjwt "github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const jwtGrantType = "urn:ietf:params:oauth:grant-type:jwt-bearer"

// jwtGrantHttpClient is shared by all grant calls, so its pool keeps connections to Keycloak open between them.
// http.DefaultTransport keeps 2 idle connections per host; under parallel load every further connection
// would be closed after use and dialed again on the next call.
var jwtGrantHttpClient = func() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 128
	transport.MaxIdleConnsPerHost = 64
	transport.IdleConnTimeout = 90 * time.Second
	return &http.Client{Timeout: 30 * time.Second, Transport: transport}
}()

// JWTGrantRetryWait is the pause before the single retry after "Invalid signature".
// Keycloak reloads an unknown kid from the JWKS URL at most every 10 seconds, so a freshly
// rotated key may be rejected once. Tests may shorten it.
var JWTGrantRetryWait = 11 * time.Second

const jwtGrantAssertionLifetime = 60 * time.Second

type assertionKey struct {
	key *ecdsa.PrivateKey
	kid string
}

// AssertionKeys holds EC P-256 private keys for signing JWT authorization grant assertions.
// The first key signs, all keys are published by JWKSHandler.
type AssertionKeys struct {
	keys []assertionKey
}

// LoadAssertionKeys parses one or more PEM blocks ("PRIVATE KEY" PKCS#8 or "EC PRIVATE KEY" SEC1) of EC P-256 keys.
func LoadAssertionKeys(pemData string) (AssertionKeys, error) {
	var result AssertionKeys
	rest := []byte(pemData)
	for {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		var key *ecdsa.PrivateKey
		switch block.Type {
		case "PRIVATE KEY":
			parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
			if err != nil {
				return AssertionKeys{}, fmt.Errorf("invalid PKCS#8 assertion key: %w", err)
			}
			ecKey, ok := parsed.(*ecdsa.PrivateKey)
			if !ok {
				return AssertionKeys{}, errors.New("assertion key is not an EC key")
			}
			key = ecKey
		case "EC PRIVATE KEY":
			parsed, err := x509.ParseECPrivateKey(block.Bytes)
			if err != nil {
				return AssertionKeys{}, fmt.Errorf("invalid SEC1 assertion key: %w", err)
			}
			key = parsed
		default:
			return AssertionKeys{}, fmt.Errorf("unsupported PEM block type %q for assertion key", block.Type)
		}
		if key.Curve != elliptic.P256() {
			return AssertionKeys{}, errors.New("assertion key must use curve P-256")
		}
		result.keys = append(result.keys, assertionKey{key: key, kid: thumbprint(&key.PublicKey)})
	}
	if len(result.keys) == 0 {
		return AssertionKeys{}, errors.New("no assertion key found")
	}
	return result, nil
}

func padded32(b []byte) []byte {
	out := make([]byte, 32)
	copy(out[32-len(b):], b)
	return out
}

func thumbprint(pub *ecdsa.PublicKey) string {
	x := base64.RawURLEncoding.EncodeToString(padded32(pub.X.Bytes()))
	y := base64.RawURLEncoding.EncodeToString(padded32(pub.Y.Bytes()))
	// RFC 7638: required members only, lexicographic order, no whitespace
	canonical := `{"crv":"P-256","kty":"EC","x":"` + x + `","y":"` + y + `"}`
	sum := sha256.Sum256([]byte(canonical))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

type jwk struct {
	Kty string `json:"kty"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
}

// JWKSHandler serves the public parts of all keys as JWKS.
func JWKSHandler(keys AssertionKeys) http.Handler {
	set := struct {
		Keys []jwk `json:"keys"`
	}{Keys: []jwk{}}
	for _, k := range keys.keys {
		set.Keys = append(set.Keys, jwk{
			Kty: "EC",
			Crv: "P-256",
			X:   base64.RawURLEncoding.EncodeToString(padded32(k.key.PublicKey.X.Bytes())),
			Y:   base64.RawURLEncoding.EncodeToString(padded32(k.key.PublicKey.Y.Bytes())),
			Kid: k.kid,
			Use: "sig",
			Alg: "ES256",
		})
	}
	body, err := json.Marshal(set)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err != nil {
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
}

func (keys AssertionKeys) signAssertion(issuer, audience, userId string) (string, error) {
	if len(keys.keys) == 0 {
		return "", errors.New("no assertion key loaded")
	}
	now := time.Now()
	signer := keys.keys[0]
	token := golangjwt.NewWithClaims(golangjwt.SigningMethodES256, golangjwt.MapClaims{
		"iss": issuer,
		"sub": userId,
		"aud": audience,
		"iat": now.Unix(),
		"exp": now.Add(jwtGrantAssertionLifetime).Unix(),
		"jti": uuid.NewString(),
	})
	token.Header["kid"] = signer.kid
	return token.SignedString(signer.key)
}

// ExchangeUserTokenJWTGrant obtains a user token with the JWT authorization grant (RFC 7523).
// The assertion is signed by the first of keys, Keycloak verifies it against the JWKS served at the issuer.
// An "Invalid signature" rejection is retried once after JWTGrantRetryWait, to bridge a key rotation.
func ExchangeUserTokenJWTGrant(keycloakEndpoint, clientId, clientSecret, issuer string, keys AssertionKeys, userId string) (token Token, expiration time.Duration, err error) {
	realmUrl := keycloakEndpoint + "/auth/realms/master"
	for attempt := 0; ; attempt++ {
		var assertion string
		assertion, err = keys.signAssertion(issuer, realmUrl, userId)
		if err != nil {
			return
		}
		var resp *http.Response
		resp, err = jwtGrantHttpClient.PostForm(realmUrl+"/protocol/openid-connect/token", url.Values{
			"client_id":     {clientId},
			"client_secret": {clientSecret},
			"grant_type":    {jwtGrantType},
			"assertion":     {assertion},
		})
		if err != nil {
			// the url.Error would carry the request URL only, never the form
			return
		}
		if resp.StatusCode == http.StatusOK {
			var openIdToken OpenidToken
			err = json.NewDecoder(resp.Body).Decode(&openIdToken)
			// read to EOF, an unread rest keeps the connection from returning to the pool
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
			resp.Body.Close()
			if err != nil {
				return
			}
			token, err = Parse("Bearer " + openIdToken.AccessToken)
			return token, (time.Duration(openIdToken.ExpiresIn - 5)) * time.Second, err // subtract 5 seconds from expiration as a buffer
		}
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
		var errResp struct {
			Error            string `json:"error"`
			ErrorDescription string `json:"error_description"`
		}
		_ = json.Unmarshal(body, &errResp)
		if attempt == 0 && resp.StatusCode == http.StatusBadRequest && errResp.Error == "invalid_grant" &&
			strings.Contains(errResp.ErrorDescription, "Invalid signature") {
			time.Sleep(JWTGrantRetryWait)
			continue
		}
		err = fmt.Errorf("jwt grant failed: status %d, error=%q, error_description=%q", resp.StatusCode, errResp.Error, errResp.ErrorDescription)
		return
	}
}

// JWTGrantTokenSource returns user tokens from the JWT authorization grant and keeps each until shortly before it expires.
// Concurrent requests for the same user while no valid token is cached share one grant call.
// Failed grants are not cached.
// Without keys it uses the legacy token exchange (ExchangeUserToken), so a service can be deployed
// before its keys and identity provider exist.
type JWTGrantTokenSource struct {
	keycloakEndpoint string
	clientId         string
	clientSecret     string
	issuer           string
	keys             AssertionKeys

	mux       sync.Mutex
	tokens    map[string]cachedGrantToken
	inflight  map[string]*grantCall
	lastSweep time.Time
}

type cachedGrantToken struct {
	token   Token
	expires time.Time
}

type grantCall struct {
	done  chan struct{}
	token Token
	err   error
}

// jwtGrantSweepInterval bounds how often expired tokens are removed from a JWTGrantTokenSource.
const jwtGrantSweepInterval = time.Minute

func NewJWTGrantTokenSource(keycloakEndpoint, clientId, clientSecret, issuer string, keys AssertionKeys) *JWTGrantTokenSource {
	return &JWTGrantTokenSource{
		keycloakEndpoint: keycloakEndpoint,
		clientId:         clientId,
		clientSecret:     clientSecret,
		issuer:           issuer,
		keys:             keys,
		tokens:           map[string]cachedGrantToken{},
		inflight:         map[string]*grantCall{},
	}
}

// Token returns a valid user token for userId, from the cache or from a new grant.
func (this *JWTGrantTokenSource) Token(userId string) (Token, error) {
	now := time.Now()
	this.mux.Lock()
	if now.Sub(this.lastSweep) > jwtGrantSweepInterval {
		for id, cached := range this.tokens {
			if !now.Before(cached.expires) {
				delete(this.tokens, id)
			}
		}
		this.lastSweep = now
	}
	if cached, ok := this.tokens[userId]; ok && now.Before(cached.expires) {
		this.mux.Unlock()
		return cached.token, nil
	}
	if call, ok := this.inflight[userId]; ok {
		this.mux.Unlock()
		<-call.done
		return call.token, call.err
	}
	call := &grantCall{done: make(chan struct{})}
	this.inflight[userId] = call
	this.mux.Unlock()

	var expiration time.Duration
	// deferred, so that waiters are released even if the grant panics (net/http recovers handler panics)
	defer func() {
		this.mux.Lock()
		delete(this.inflight, userId)
		if call.err == nil && expiration > 0 {
			this.tokens[userId] = cachedGrantToken{token: call.token, expires: time.Now().Add(expiration)}
		}
		this.mux.Unlock()
		close(call.done)
	}()
	call.err = errors.New("jwt grant aborted")
	if len(this.keys.keys) == 0 {
		call.token, expiration, call.err = ExchangeUserToken(this.keycloakEndpoint, this.clientId, this.clientSecret, userId)
	} else {
		call.token, expiration, call.err = ExchangeUserTokenJWTGrant(this.keycloakEndpoint, this.clientId, this.clientSecret, this.issuer, this.keys, userId)
	}
	return call.token, call.err
}
