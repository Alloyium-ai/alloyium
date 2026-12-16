// SPDX-License-Identifier: AGPL-3.0-only
// Developer acceptance only. The production image excludes this binary and issuer.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"github.com/coreos/go-oidc/v3/oidc"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"

	"alloyium.local/kernel-poc/internal/control"
	"alloyium.local/kernel-poc/internal/control/oidctest"
)

func keyFile(path string) (ed25519.PrivateKey, error) {
	data, err := os.ReadFile(path)
	if err == nil && len(data) == 64 {
		return data, nil
	}
	if !os.IsNotExist(err) {
		return nil, fmt.Errorf("fixture key unavailable")
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	err = os.WriteFile(path, key, 0600)
	return key, err
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	data := os.Getenv("FIXTURE_DATA")
	web := os.Getenv("FIXTURE_WEB")
	if data == "" || web == "" {
		return fmt.Errorf("set private FIXTURE_DATA and built FIXTURE_WEB directories")
	}
	if err := os.MkdirAll(data, 0700); err != nil {
		return err
	}
	s, err := control.OpenStore(filepath.Join(data, "store"))
	if err != nil {
		return err
	}
	defer s.DB.Close()
	agent, err := keyFile(filepath.Join(data, "agent.key"))
	if err != nil {
		return err
	}
	node, err := keyFile(filepath.Join(data, "node.key"))
	if err != nil {
		return err
	}
	for _, svc := range []control.Service{{Subject: "synthetic-worker-1", Kind: "agent", PublicKey: control.EncodePublic(agent.Public().(ed25519.PublicKey)), Scopes: []string{"policy:read", "proposal:create", "request:create", "request:read", "run:read"}, Enabled: true}, {Subject: "synthetic-node-service", Kind: "service", PublicKey: control.EncodePublic(node.Public().(ed25519.PublicKey)), Scopes: []string{"policy:read", "request:read", "run:read", "admission:write", "admission:read", "admission:release", "evidence:write"}, Node: "kernel-poc-disposable", Enabled: true}} {
		var old string
		e := s.DB.QueryRow("SELECT public_key FROM services WHERE subject=?", svc.Subject).Scan(&old)
		if e == nil {
			if old != svc.PublicKey {
				return fmt.Errorf("fixture key changed")
			}
			continue
		}
		_, e = s.RegisterService(control.Operation{Actor: control.Actor{Subject: "synthetic-deployment", Kind: "system", Scopes: []string{"agents:write"}}, RequestID: "fixture-enrollment"}, svc)
		if e != nil {
			return e
		}
	}
	issuer := oidctest.NewTLS()
	defer issuer.Close()
	var active atomic.Value
	active.Store(handlerSlot{http.NotFoundHandler()})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { active.Load().(handlerSlot).Handler.ServeHTTP(w, r) }))
	server.Listener.Close()
	server.Listener, err = net.Listen("tcp", "127.0.0.1:"+fixturePort())
	if err != nil {
		return err
	}
	server.StartTLS()
	defer server.Close()
	issuer.Redirect = server.URL + "/auth/callback"
	auth, err := control.NewAuth(oidc.ClientContext(context.Background(), issuer.Server.Client()), s, control.AuthConfig{Issuer: issuer.URL(), ClientID: issuer.ClientID, ClientSecret: issuer.Secret, PublicURL: server.URL, GroupRoles: map[string][]string{"admins": {"admin"}, "editors": {"editor"}, "viewers": {"viewer"}, "approvers": {"approver"}, "auditors": {"auditor"}}})
	if err != nil {
		return err
	}
	app := control.NewServer(s, auth, filepath.Join(data, "spool"), web)
	app.FixtureLabel = "Synthetic developer acceptance"
	active.Store(handlerSlot{app.Handler()})
	if target := os.Getenv("FIXTURE_PROXY_TARGET"); target != "" {
		u, e := url.Parse(target)
		if e != nil || u.Scheme != "http" || u.Hostname() != "127.0.0.1" {
			return fmt.Errorf("fixture proxy requires a loopback target")
		}
		active.Store(handlerSlot{httputil.NewSingleHostReverseProxy(u)})
		s.DB.Close()
	}
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.TLS.Certificates[0].Certificate[0]})
	if err = os.WriteFile(filepath.Join(data, "ca.pem"), cert, 0644); err != nil {
		return err
	}
	cfg := map[string]string{"issuer": issuer.URL(), "client_id": issuer.ClientID, "url": server.URL, "audience": server.URL, "authority": control.EncodePublic(s.Authority.Public().(ed25519.PublicKey)), "agent": "synthetic-worker-1", "agent_key": control.EncodePublic(agent.Public().(ed25519.PublicKey)), "subject": "synthetic-node-service", "private_key_file": filepath.Join(data, "node.key"), "ca_file": filepath.Join(data, "ca.pem")}
	blob, _ := json.Marshal(cfg)
	if err = os.WriteFile(filepath.Join(data, "public-config.json"), blob, 0644); err != nil {
		return err
	}
	if err = os.WriteFile(filepath.Join(data, "client-secret"), []byte(issuer.Secret), 0600); err != nil {
		return err
	}
	fmt.Printf("FIXTURE_READY %s; synthetic issuer only; production image excludes this fixture\n", server.URL)
	closed := make(chan os.Signal, 1)
	signal.Notify(closed, syscall.SIGINT, syscall.SIGTERM)
	<-closed
	return nil
}

func fixturePort() string {
	if value := os.Getenv("FIXTURE_PORT"); value != "" {
		return value
	}
	return "19443"
}

type handlerSlot struct{ Handler http.Handler }
