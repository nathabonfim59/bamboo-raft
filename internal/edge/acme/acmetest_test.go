package acme

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json/v2"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/crypto/acme"
)

// acmeTestCA is an in-process ACME server (RFC 8555, as far as an order with
// dns-01 challenges needs). It validates challenges against an acmeTestDNS and
// signs with its own CA. It does not check request signatures.
type acmeTestCA struct {
	url    string
	caFile string // the root of the server's HTTPS certificate
	roots  *x509.CertPool
	dns    *acmeTestDNS

	key  *ecdsa.PrivateKey
	cert *x509.Certificate

	// now and lifetime date the issued certificates.
	now      func() time.Time
	lifetime time.Duration

	refuseChallenges atomic.Bool
	nonces           atomic.Int64

	mu       sync.Mutex
	accounts []string // JWK thumbprints; the account URL ends in index+1
	orders   []*acmeTestOrder
	authzs   []*acmeTestAuthz
}

type acmeTestOrder struct {
	names  []string
	authzs []int
	chain  []byte
}

type acmeTestAuthz struct {
	name       string // without the wildcard label
	wildcard   bool
	thumbprint string
	status     string
}

func (a *acmeTestAuthz) token(id int) string { return fmt.Sprintf("token-%d", id) }

func newACMETestCA(t *testing.T) *acmeTestCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "acme test CA"},
		NotBefore:             time.Now().Add(-24 * time.Hour),
		NotAfter:              time.Now().Add(10 * 365 * 24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	ca := &acmeTestCA{
		dns:      &acmeTestDNS{records: map[string][]string{}},
		key:      key,
		cert:     cert,
		roots:    x509.NewCertPool(),
		now:      time.Now,
		lifetime: 90 * 24 * time.Hour,
	}
	ca.roots.AddCert(cert)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /directory", ca.directory)
	mux.HandleFunc("/nonce", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("POST /account", ca.newAccount)
	mux.HandleFunc("POST /order", ca.newOrder)
	mux.HandleFunc("POST /order/{id}", ca.getOrder)
	mux.HandleFunc("POST /authz/{id}", ca.getAuthz)
	mux.HandleFunc("POST /challenge/{id}", ca.challenge)
	mux.HandleFunc("POST /finalize/{id}", ca.finalize)
	mux.HandleFunc("POST /certificate/{id}", ca.certificate)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Replay-Nonce", "nonce-"+strconv.FormatInt(ca.nonces.Add(1), 10))
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	ca.url = server.URL
	ca.caFile = filepath.Join(t.TempDir(), "acme-server.pem")
	root := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(ca.caFile, root, 0o600); err != nil {
		t.Fatal(err)
	}
	return ca
}

// orderCount is how many certificates have been ordered.
func (ca *acmeTestCA) orderCount() int {
	ca.mu.Lock()
	defer ca.mu.Unlock()
	return len(ca.orders)
}

// accountCount is how many accounts have been registered.
func (ca *acmeTestCA) accountCount() int {
	ca.mu.Lock()
	defer ca.mu.Unlock()
	return len(ca.accounts)
}

// forgetAccounts drops every account, as a reset test authority does.
func (ca *acmeTestCA) forgetAccounts() {
	ca.mu.Lock()
	defer ca.mu.Unlock()
	for i := range ca.accounts {
		ca.accounts[i] = ""
	}
}

// acmeTestRequest decodes a JWS request into its protected header and payload.
func acmeTestRequest(r *http.Request, payload any) (header acmeTestHeader, err error) {
	var jws struct {
		Protected string `json:"protected"`
		Payload   string `json:"payload"`
	}
	if err := json.UnmarshalRead(r.Body, &jws); err != nil {
		return header, err
	}
	protected, err := base64.RawURLEncoding.DecodeString(jws.Protected)
	if err != nil {
		return header, err
	}
	if err := json.Unmarshal(protected, &header); err != nil {
		return header, err
	}
	body, err := base64.RawURLEncoding.DecodeString(jws.Payload)
	if err != nil || payload == nil {
		return header, err
	}
	return header, json.Unmarshal(body, payload)
}

type acmeTestHeader struct {
	KID string `json:"kid"`
	JWK *struct {
		X string `json:"x"`
		Y string `json:"y"`
	} `json:"jwk"`
}

func acmeTestReply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, body)
}

func acmeTestProblem(w http.ResponseWriter, status int, kind, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, map[string]any{"type": "urn:ietf:params:acme:error:" + kind, "detail": detail})
}

func (ca *acmeTestCA) directory(w http.ResponseWriter, _ *http.Request) {
	acmeTestReply(w, http.StatusOK, map[string]any{
		"newNonce":   ca.url + "/nonce",
		"newAccount": ca.url + "/account",
		"newOrder":   ca.url + "/order",
		"meta":       map[string]any{"termsOfService": ca.url + "/terms"},
	})
}

func (ca *acmeTestCA) newAccount(w http.ResponseWriter, r *http.Request) {
	header, err := acmeTestRequest(r, nil)
	if err != nil || header.JWK == nil {
		acmeTestProblem(w, http.StatusBadRequest, "malformed", "no key")
		return
	}
	x, errX := base64.RawURLEncoding.DecodeString(header.JWK.X)
	y, errY := base64.RawURLEncoding.DecodeString(header.JWK.Y)
	public, errKey := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), slices.Concat([]byte{4}, x, y))
	if errX != nil || errY != nil || errKey != nil {
		acmeTestProblem(w, http.StatusBadRequest, "badPublicKey", "not a P-256 key")
		return
	}
	thumbprint, err := acme.JWKThumbprint(public)
	if err != nil {
		acmeTestProblem(w, http.StatusBadRequest, "badPublicKey", err.Error())
		return
	}
	ca.mu.Lock()
	defer ca.mu.Unlock()
	status := http.StatusOK
	i := slices.Index(ca.accounts, thumbprint)
	if i < 0 {
		ca.accounts = append(ca.accounts, thumbprint)
		i, status = len(ca.accounts)-1, http.StatusCreated
	}
	w.Header().Set("Location", fmt.Sprintf("%s/account/%d", ca.url, i+1))
	acmeTestReply(w, status, map[string]any{"status": "valid"})
}

// thumbprint returns the key of the account a request is signed as, or "". The
// caller holds mu.
func (ca *acmeTestCA) thumbprint(kid string) string {
	n, err := strconv.Atoi(strings.TrimPrefix(kid, ca.url+"/account/"))
	if err != nil || n < 1 || n > len(ca.accounts) {
		return ""
	}
	return ca.accounts[n-1]
}

func (ca *acmeTestCA) newOrder(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Identifiers []struct {
			Value string `json:"value"`
		} `json:"identifiers"`
	}
	header, err := acmeTestRequest(r, &request)
	if err != nil {
		acmeTestProblem(w, http.StatusBadRequest, "malformed", err.Error())
		return
	}
	ca.mu.Lock()
	defer ca.mu.Unlock()
	thumbprint := ca.thumbprint(header.KID)
	if thumbprint == "" {
		acmeTestProblem(w, http.StatusBadRequest, "accountDoesNotExist", "unknown account")
		return
	}
	order := &acmeTestOrder{}
	for _, identifier := range request.Identifiers {
		name, wildcard := strings.CutPrefix(identifier.Value, "*.")
		order.names = append(order.names, identifier.Value)
		order.authzs = append(order.authzs, len(ca.authzs))
		ca.authzs = append(ca.authzs, &acmeTestAuthz{name: name, wildcard: wildcard, thumbprint: thumbprint, status: "pending"})
	}
	ca.orders = append(ca.orders, order)
	id := len(ca.orders) - 1
	w.Header().Set("Location", fmt.Sprintf("%s/order/%d", ca.url, id))
	acmeTestReply(w, http.StatusCreated, ca.orderBody(id))
}

// orderBody describes order id. The caller holds mu.
func (ca *acmeTestCA) orderBody(id int) map[string]any {
	order := ca.orders[id]
	status := "ready"
	var authzs []string
	for _, i := range order.authzs {
		authzs = append(authzs, fmt.Sprintf("%s/authz/%d", ca.url, i))
		switch s := ca.authzs[i].status; {
		case s == "invalid":
			status = "invalid"
		case s != "valid" && status == "ready":
			status = "pending"
		}
	}
	body := map[string]any{"authorizations": authzs, "finalize": fmt.Sprintf("%s/finalize/%d", ca.url, id)}
	if order.chain != nil {
		status = "valid"
		body["certificate"] = fmt.Sprintf("%s/certificate/%d", ca.url, id)
	}
	body["status"] = status
	return body
}

// acmeTestID returns the numeric id of a request's path if it is below n,
// writing 404 for any other.
func acmeTestID(w http.ResponseWriter, r *http.Request, n int) (int, bool) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 0 || id >= n {
		acmeTestProblem(w, http.StatusNotFound, "malformed", "no such object")
		return 0, false
	}
	return id, true
}

func (ca *acmeTestCA) getOrder(w http.ResponseWriter, r *http.Request) {
	ca.mu.Lock()
	defer ca.mu.Unlock()
	if id, ok := acmeTestID(w, r, len(ca.orders)); ok {
		acmeTestReply(w, http.StatusOK, ca.orderBody(id))
	}
}

// challengeBody describes the dns-01 challenge of authorization id. The caller
// holds mu.
func (ca *acmeTestCA) challengeBody(id int) map[string]any {
	return map[string]any{
		"type": "dns-01", "url": fmt.Sprintf("%s/challenge/%d", ca.url, id),
		"token": ca.authzs[id].token(id), "status": ca.authzs[id].status,
	}
}

func (ca *acmeTestCA) getAuthz(w http.ResponseWriter, r *http.Request) {
	ca.mu.Lock()
	defer ca.mu.Unlock()
	id, ok := acmeTestID(w, r, len(ca.authzs))
	if !ok {
		return
	}
	authz := ca.authzs[id]
	acmeTestReply(w, http.StatusOK, map[string]any{
		"status": authz.status, "wildcard": authz.wildcard,
		"identifier": map[string]any{"type": "dns", "value": authz.name},
		"challenges": []any{ca.challengeBody(id)},
	})
}

func (ca *acmeTestCA) challenge(w http.ResponseWriter, r *http.Request) {
	ca.mu.Lock()
	defer ca.mu.Unlock()
	id, ok := acmeTestID(w, r, len(ca.authzs))
	if !ok {
		return
	}
	if ca.refuseChallenges.Load() {
		acmeTestProblem(w, http.StatusForbidden, "unauthorized", "challenge refused")
		return
	}
	authz := ca.authzs[id]
	digest := sha256.Sum256([]byte(authz.token(id) + "." + authz.thumbprint))
	authz.status = "invalid"
	if ca.dns.has("_acme-challenge."+authz.name, base64.RawURLEncoding.EncodeToString(digest[:])) {
		authz.status = "valid"
	}
	acmeTestReply(w, http.StatusOK, ca.challengeBody(id))
}

func (ca *acmeTestCA) finalize(w http.ResponseWriter, r *http.Request) {
	var request struct {
		CSR string `json:"csr"`
	}
	if _, err := acmeTestRequest(r, &request); err != nil {
		acmeTestProblem(w, http.StatusBadRequest, "malformed", err.Error())
		return
	}
	ca.mu.Lock()
	defer ca.mu.Unlock()
	id, ok := acmeTestID(w, r, len(ca.orders))
	if !ok {
		return
	}
	der, err := base64.RawURLEncoding.DecodeString(request.CSR)
	if err != nil {
		acmeTestProblem(w, http.StatusBadRequest, "badCSR", err.Error())
		return
	}
	csr, err := x509.ParseCertificateRequest(der)
	if err != nil || csr.CheckSignature() != nil || !slices.Equal(csr.DNSNames, ca.orders[id].names) || ca.orderBody(id)["status"] != "ready" {
		acmeTestProblem(w, http.StatusForbidden, "badCSR", "the request does not match a ready order")
		return
	}
	now := ca.now()
	leaf, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(int64(id) + 2),
		DNSNames:     csr.DNSNames,
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(ca.lifetime),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, ca.cert, csr.PublicKey, ca.key)
	if err != nil {
		acmeTestProblem(w, http.StatusBadRequest, "badCSR", err.Error())
		return
	}
	ca.orders[id].chain = slices.Concat(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf}),
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ca.cert.Raw}))
	w.Header().Set("Location", fmt.Sprintf("%s/order/%d", ca.url, id))
	acmeTestReply(w, http.StatusOK, ca.orderBody(id))
}

func (ca *acmeTestCA) certificate(w http.ResponseWriter, r *http.Request) {
	ca.mu.Lock()
	defer ca.mu.Unlock()
	if id, ok := acmeTestID(w, r, len(ca.orders)); ok {
		w.Header().Set("Content-Type", "application/pem-certificate-chain")
		_, _ = w.Write(ca.orders[id].chain)
	}
}

// acmeTestDNS is a DNSProvider that records what was published and removed.
type acmeTestDNS struct {
	mu         sync.Mutex
	records    map[string][]string
	presented  []string // record names, in order
	cleaned    []string
	cleanupErr []error // ctx.Err() seen by each cleanup
	presentErr error
}

func (d *acmeTestDNS) Present(_ context.Context, fqdn, value string) (func(context.Context) error, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.presentErr != nil {
		return nil, d.presentErr
	}
	d.records[fqdn] = append(d.records[fqdn], value)
	d.presented = append(d.presented, fqdn)
	return func(ctx context.Context) error {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.records[fqdn] = slices.DeleteFunc(d.records[fqdn], func(v string) bool { return v == value })
		d.cleaned = append(d.cleaned, fqdn)
		d.cleanupErr = append(d.cleanupErr, ctx.Err())
		return nil
	}, nil
}

func (d *acmeTestDNS) has(fqdn, value string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Contains(d.records[fqdn], value)
}

// wait is the propagation check: the record is visible as soon as it exists.
func (d *acmeTestDNS) wait(_ context.Context, fqdn, value string) error {
	if !d.has(fqdn, value) {
		return errors.New("the record was never published")
	}
	return nil
}

// calls returns the names presented and cleaned up so far.
func (d *acmeTestDNS) calls() (presented, cleaned []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.presented), slices.Clone(d.cleaned)
}
