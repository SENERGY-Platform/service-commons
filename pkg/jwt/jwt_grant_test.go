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
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	golangjwt "github.com/golang-jwt/jwt/v5"
)

func genECPEM(t *testing.T, curve elliptic.Curve, sec1 bool) (*ecdsa.PrivateKey, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(curve, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var block *pem.Block
	if sec1 {
		der, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		block = &pem.Block{Type: "EC PRIVATE KEY", Bytes: der}
	} else {
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		block = &pem.Block{Type: "PRIVATE KEY", Bytes: der}
	}
	return key, string(pem.EncodeToMemory(block))
}

type jwksDoc struct {
	Keys []map[string]string `json:"keys"`
}

// publicKeys lists kid, x and y of the loaded keys, the members Keycloak gets in the JWKS of the identity provider.
func publicKeys(keys AssertionKeys) jwksDoc {
	doc := jwksDoc{}
	for _, k := range keys.keys {
		doc.Keys = append(doc.Keys, map[string]string{
			"kid": k.kid,
			"x":   base64.RawURLEncoding.EncodeToString(k.key.X.FillBytes(make([]byte, 32))),
			"y":   base64.RawURLEncoding.EncodeToString(k.key.Y.FillBytes(make([]byte, 32))),
		})
	}
	return doc
}

func pubFromJWK(t *testing.T, k map[string]string) *ecdsa.PublicKey {
	t.Helper()
	x, err := base64.RawURLEncoding.DecodeString(k["x"])
	if err != nil {
		t.Fatal(err)
	}
	y, err := base64.RawURLEncoding.DecodeString(k["y"])
	if err != nil {
		t.Fatal(err)
	}
	return &ecdsa.PublicKey{Curve: elliptic.P256(), X: new(big.Int).SetBytes(x), Y: new(big.Int).SetBytes(y)}
}

func accessTokenResponse(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	at, err := golangjwt.NewWithClaims(golangjwt.SigningMethodHS256, golangjwt.MapClaims{"sub": "user-1"}).SignedString([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(OpenidToken{AccessToken: at, ExpiresIn: 300})
}

func TestExchangeUserTokenJWTGrant(t *testing.T) {
	_, pemData := genECPEM(t, elliptic.P256(), false)
	keys, err := LoadAssertionKeys(pemData)
	if err != nil {
		t.Fatal(err)
	}
	jwks := publicKeys(keys)

	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/auth/realms/master/protocol/openid-connect/token" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if err := r.ParseForm(); err != nil {
			t.Fatal(err)
		}
		for k, want := range map[string]string{
			"grant_type":    "urn:ietf:params:oauth:grant-type:jwt-bearer",
			"client_id":     "client",
			"client_secret": "secret",
		} {
			if got := r.PostForm.Get(k); got != want {
				t.Errorf("%s: got %q want %q", k, got, want)
			}
		}
		if r.PostForm.Has("scope") {
			t.Error("unexpected scope")
		}
		claims := golangjwt.MapClaims{}
		parsed, err := golangjwt.ParseWithClaims(r.PostForm.Get("assertion"), claims, func(tok *golangjwt.Token) (any, error) {
			kid, _ := tok.Header["kid"].(string)
			for _, k := range jwks.Keys {
				if k["kid"] == kid {
					return pubFromJWK(t, k), nil
				}
			}
			t.Errorf("kid %q not in jwks", kid)
			return nil, golangjwt.ErrTokenUnverifiable
		}, golangjwt.WithValidMethods([]string{"ES256"}))
		if err != nil || !parsed.Valid {
			t.Errorf("assertion invalid: %v", err)
			http.Error(w, "bad", http.StatusBadRequest)
			return
		}
		if parsed.Header["typ"] != "JWT" {
			t.Errorf("typ: %v", parsed.Header["typ"])
		}
		aud, _ := claims.GetAudience()
		if claims["iss"] != "https://jwt-grant.invalid/client" || claims["sub"] != "user-1" || len(aud) != 1 || aud[0] != server.URL+"/auth/realms/master" {
			t.Errorf("unexpected claims %v", claims)
		}
		iat, _ := claims.GetIssuedAt()
		exp, _ := claims.GetExpirationTime()
		if d := exp.Sub(iat.Time); d != 60*time.Second {
			t.Errorf("exp-iat = %v", d)
		}
		if jti, _ := claims["jti"].(string); len(jti) != 36 {
			t.Errorf("jti %q", jti)
		}
		accessTokenResponse(t, w)
	}))
	defer server.Close()

	token, exp, err := ExchangeUserTokenJWTGrant(server.URL, "client", "secret", keys, "user-1")
	if err != nil {
		t.Fatal(err)
	}
	if token.GetUserId() != "user-1" && token.Sub != "user-1" {
		t.Errorf("unexpected token %+v", token)
	}
	if exp != 295*time.Second {
		t.Errorf("exp %v", exp)
	}
}

func TestExchangeUserTokenJWTGrantError(t *testing.T) {
	_, pemData := genECPEM(t, elliptic.P256(), false)
	keys, _ := LoadAssertionKeys(pemData)

	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"Token reuse detected"}`))
	}))
	defer server.Close()

	_, _, err := ExchangeUserTokenJWTGrant(server.URL, "c", "topsecret", keys, "u")
	if err == nil {
		t.Fatal("expected error")
	}
	if calls.Load() != 1 {
		t.Errorf("calls=%d", calls.Load())
	}
	for _, want := range []string{"400", "invalid_grant", "Token reuse detected"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "topsecret") {
		t.Error("error contains secret")
	}
}

// realm.py in rancher-2-defs builds the same issuer for the identity provider of each client.
func TestJWTGrantIssuer(t *testing.T) {
	if got := JWTGrantIssuer("cert-kong-proxy"); got != "https://jwt-grant.invalid/cert-kong-proxy" {
		t.Errorf("issuer %q", got)
	}
}

func TestTwoKeys(t *testing.T) {
	k1, p1 := genECPEM(t, elliptic.P256(), false)
	k2, p2 := genECPEM(t, elliptic.P256(), true)
	keys, err := LoadAssertionKeys(p1 + "\n" + p2)
	if err != nil {
		t.Fatal(err)
	}
	doc := publicKeys(keys)
	if len(doc.Keys) != 2 {
		t.Fatalf("keys: %v", doc.Keys)
	}
	for i, k := range []*ecdsa.PrivateKey{k1, k2} {
		if !pubFromJWK(t, doc.Keys[i]).Equal(&k.PublicKey) {
			t.Errorf("key %d mismatch", i)
		}
	}

	assertion, err := keys.signAssertion("iss", "aud", "u")
	if err != nil {
		t.Fatal(err)
	}
	tok, err := golangjwt.Parse(assertion, func(*golangjwt.Token) (any, error) { return &k1.PublicKey, nil }, golangjwt.WithValidMethods([]string{"ES256"}))
	if err != nil || !tok.Valid {
		t.Errorf("first key must sign: %v", err)
	}
	if tok.Header["kid"] != doc.Keys[0]["kid"] {
		t.Errorf("kid %v", tok.Header["kid"])
	}
}

func TestThumbprint(t *testing.T) {
	key, pemData := genECPEM(t, elliptic.P256(), false)
	keys, err := LoadAssertionKeys(pemData)
	if err != nil {
		t.Fatal(err)
	}
	// independent reference: marshal the canonical member set with encoding/json (sorted map keys)
	x := base64.RawURLEncoding.EncodeToString(key.X.FillBytes(make([]byte, 32)))
	y := base64.RawURLEncoding.EncodeToString(key.Y.FillBytes(make([]byte, 32)))
	canonical, _ := json.Marshal(map[string]string{"kty": "EC", "crv": "P-256", "x": x, "y": y})
	sum := sha256.Sum256(canonical)
	want := base64.RawURLEncoding.EncodeToString(sum[:])
	if keys.keys[0].kid != want {
		t.Errorf("kid %q want %q", keys.keys[0].kid, want)
	}
	if strings.Contains(want, "=") {
		t.Error("padding")
	}
}

func TestLoadAssertionKeysRejects(t *testing.T) {
	_, p384 := genECPEM(t, elliptic.P384(), false)
	_, p384sec1 := genECPEM(t, elliptic.P384(), true)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKCS8PrivateKey(rsaKey)
	rsaPKCS8 := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	rsaPKCS1 := string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(rsaKey)}))
	_, good := genECPEM(t, elliptic.P256(), false)

	for name, in := range map[string]string{
		"empty":         "",
		"garbage":       "not pem",
		"p384":          p384,
		"p384 sec1":     p384sec1,
		"rsa pkcs8":     rsaPKCS8,
		"rsa pkcs1":     rsaPKCS1,
		"good then rsa": good + rsaPKCS8,
	} {
		if _, err := LoadAssertionKeys(in); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func testGrantKeys(t testing.TB) AssertionKeys {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := LoadAssertionKeys(string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})))
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

// countingServer answers every grant with a token valid for expiresIn seconds and counts requests and new connections.
func countingServer(t testing.TB, expiresIn int, delay time.Duration) (server *httptest.Server, requests *atomic.Int64, conns *atomic.Int64) {
	requests, conns = &atomic.Int64{}, &atomic.Int64{}
	at, err := golangjwt.NewWithClaims(golangjwt.SigningMethodHS256, golangjwt.MapClaims{"sub": "user-1"}).SignedString([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		time.Sleep(delay)
		w.Header().Set("Content-Type", "application/json")
		// json.Encoder ends with a newline the decoder leaves unread: the drain after decoding must consume it
		_ = json.NewEncoder(w).Encode(OpenidToken{AccessToken: at, ExpiresIn: float64(expiresIn)})
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			conns.Add(1)
		}
	}
	server.Start()
	t.Cleanup(server.Close)
	return server, requests, conns
}

func TestJWTGrantConnectionReuse(t *testing.T) {
	keys := testGrantKeys(t)
	server, requests, conns := countingServer(t, 300, 5*time.Millisecond)
	const parallel, rounds = 32, 10
	for round := 0; round < rounds; round++ {
		wg := sync.WaitGroup{}
		for i := 0; i < parallel; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, _, err := ExchangeUserTokenJWTGrant(server.URL, "client", "secret", keys, "user-1"); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
	}
	if requests.Load() != parallel*rounds {
		t.Errorf("expected %d requests, got %d", parallel*rounds, requests.Load())
	}
	if conns.Load() > parallel {
		t.Errorf("expected at most %d connections for %d requests, got %d", parallel, parallel*rounds, conns.Load())
	}
}

func TestJWTGrantTokenSourceCache(t *testing.T) {
	keys := testGrantKeys(t)
	server, requests, _ := countingServer(t, 300, 0)
	source := NewJWTGrantTokenSource(server.URL, "client", "secret", keys)
	for i := 0; i < 3; i++ {
		if _, err := source.Token("user-1"); err != nil {
			t.Fatal(err)
		}
	}
	if requests.Load() != 1 {
		t.Errorf("expected 1 grant for repeated requests of one user, got %d", requests.Load())
	}
	if _, err := source.Token("user-2"); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 2 {
		t.Errorf("expected a separate grant for another user, got %d grants", requests.Load())
	}
}

func TestJWTGrantTokenSourceSharesConcurrentGrant(t *testing.T) {
	keys := testGrantKeys(t)
	server, requests, _ := countingServer(t, 300, 100*time.Millisecond)
	source := NewJWTGrantTokenSource(server.URL, "client", "secret", keys)
	wg := sync.WaitGroup{}
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			token, err := source.Token("user-1")
			if err != nil || token.GetUserId() != "user-1" {
				t.Error(err, token.GetUserId())
			}
		}()
	}
	wg.Wait()
	if requests.Load() != 1 {
		t.Errorf("expected 1 grant for 50 concurrent requests, got %d", requests.Load())
	}
}

func TestJWTGrantTokenSourceExpiry(t *testing.T) {
	keys := testGrantKeys(t)
	// expires_in 6 leaves 1 s after the 5 s buffer
	server, requests, _ := countingServer(t, 6, 0)
	source := NewJWTGrantTokenSource(server.URL, "client", "secret", keys)
	if _, err := source.Token("user-1"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)
	if _, err := source.Token("user-1"); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 2 {
		t.Errorf("expected a new grant after expiry, got %d grants", requests.Load())
	}
}

func TestJWTGrantTokenSourceDoesNotCacheErrors(t *testing.T) {
	keys := testGrantKeys(t)
	calls := atomic.Int64{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"User not found"}`))
			return
		}
		accessTokenResponse(t, w)
	}))
	defer server.Close()
	source := NewJWTGrantTokenSource(server.URL, "client", "secret", keys)
	if _, err := source.Token("user-1"); !errors.Is(err, ErrJWTGrantRejected) {
		t.Fatalf("expected ErrJWTGrantRejected from first grant, got %v", err)
	}
	if _, err := source.Token("user-1"); err != nil {
		t.Fatalf("expected the second request to grant again, got %v", err)
	}
	if calls.Load() != 2 {
		t.Errorf("expected 2 grants, got %d", calls.Load())
	}
}

func BenchmarkExchangeUserTokenJWTGrantParallel(b *testing.B) {
	keys := testGrantKeys(b)
	server, _, conns := countingServer(b, 300, 0)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, _, err := ExchangeUserTokenJWTGrant(server.URL, "client", "secret", keys, "user-1"); err != nil {
				b.Error(err)
			}
		}
	})
	b.ReportMetric(float64(conns.Load()), "conns")
}

func TestJWTGrantTokenSourceWithoutKeysUsesLegacyExchange(t *testing.T) {
	at, err := golangjwt.NewWithClaims(golangjwt.SigningMethodHS256, golangjwt.MapClaims{"sub": "user-1"}).SignedString([]byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	requests := atomic.Int64{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		if r.Form.Get("grant_type") != "urn:ietf:params:oauth:grant-type:token-exchange" ||
			r.Form.Get("requested_subject") != "user-1" || r.Form.Get("assertion") != "" {
			t.Errorf("unexpected form %v", r.Form)
		}
		_ = json.NewEncoder(w).Encode(OpenidToken{AccessToken: at, ExpiresIn: 300})
	}))
	defer server.Close()
	source := NewJWTGrantTokenSource(server.URL, "client", "secret", AssertionKeys{})
	for i := 0; i < 2; i++ {
		token, err := source.Token("user-1")
		if err != nil || token.GetUserId() != "user-1" {
			t.Fatal(err, token.GetUserId())
		}
	}
	if requests.Load() != 1 {
		t.Errorf("expected 1 cached legacy exchange, got %d", requests.Load())
	}
}

func TestJWTGrantServerErrorIsNotRejected(t *testing.T) {
	keys := testGrantKeys(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()
	_, _, err := ExchangeUserTokenJWTGrant(server.URL, "client", "secret", keys, "user-1")
	if err == nil || errors.Is(err, ErrJWTGrantRejected) {
		t.Fatalf("expected a server error that is not ErrJWTGrantRejected, got %v", err)
	}
}

func TestJWTGrantTokenSourceKeepsTokensPerUser(t *testing.T) {
	keys := testGrantKeys(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		claims := golangjwt.MapClaims{}
		if _, _, err := golangjwt.NewParser().ParseUnverified(r.Form.Get("assertion"), claims); err != nil {
			t.Error(err)
		}
		at, err := golangjwt.NewWithClaims(golangjwt.SigningMethodHS256, golangjwt.MapClaims{"sub": claims["sub"]}).SignedString([]byte("x"))
		if err != nil {
			t.Error(err)
		}
		_ = json.NewEncoder(w).Encode(OpenidToken{AccessToken: at, ExpiresIn: 300})
	}))
	defer server.Close()
	source := NewJWTGrantTokenSource(server.URL, "client", "secret", keys)
	for i := 0; i < 2; i++ {
		for _, user := range []string{"user-1", "user-2"} {
			token, err := source.Token(user)
			if err != nil {
				t.Fatal(err)
			}
			if token.GetUserId() != user {
				t.Errorf("token for %s carries user %s", user, token.GetUserId())
			}
		}
	}
}
