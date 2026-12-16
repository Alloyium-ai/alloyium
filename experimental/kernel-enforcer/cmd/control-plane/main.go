// SPDX-License-Identifier: AGPL-3.0-only
package main

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"alloyium.local/kernel-poc/internal/control"
)

func main() {
	if err := run(); err != nil {
		slog.Error("control plane stopped", "error", err.Error())
		os.Exit(1)
	}
}
func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
func run() error {
	if len(os.Args) > 1 && os.Args[1] == "openapi" {
		return json.NewEncoder(os.Stdout).Encode(control.OpenAPI())
	}
	if len(os.Args) > 1 && os.Args[1] != "restore" && os.Args[1] != "enroll" && os.Args[1] != "backup" && os.Args[1] != "public-key" {
		return errors.New("unknown command")
	}
	dir := env("CONTROL_DATA_DIR", "/var/lib/alloyium-control")
	if len(os.Args) == 4 && os.Args[1] == "restore" {
		return control.RestoreNew(os.Args[2], os.Args[3])
	}
	spool := filepath.Join(dir, "spool")
	if err := os.MkdirAll(spool, 0700); err != nil {
		return err
	}
	if err := os.Setenv("TMPDIR", spool); err != nil {
		return err
	}
	s, err := control.OpenStore(dir)
	if err != nil {
		return err
	}
	defer s.DB.Close()
	if len(os.Args) > 1 && os.Args[1] == "enroll" {
		if len(os.Args) != 3 {
			return fmt.Errorf("enroll requires a JSON service file")
		}
		data, err := os.ReadFile(os.Args[2])
		if err != nil {
			return err
		}
		var svc control.Service
		if err = json.Unmarshal(data, &svc); err != nil {
			return err
		}
		_, err = s.RegisterService(control.Operation{Actor: control.Actor{Subject: "deployment-administrator", Kind: "system", Scopes: []string{"agents:write"}}, RequestID: "deployment-enrollment"}, svc)
		return err
	}
	if len(os.Args) == 3 && os.Args[1] == "backup" {
		if err := s.Backup(os.Args[2]); err != nil {
			return err
		}
		fmt.Println("BACKUP_READY", os.Args[2])
		return nil
	}
	if len(os.Args) > 1 && os.Args[1] == "public-key" {
		fmt.Println(control.EncodePublic(s.Authority.Public().(ed25519.PublicKey)))
		return nil
	}
	live, err := control.OpenLiveConfig()
	if err != nil {
		return err
	}
	defer live.Close()
	verified, err := live.Read()
	if err != nil {
		return err
	}
	cfg := verified.Settings.AuthConfig()
	name := os.Getenv("OIDC_CLIENT_SECRET_FILE")
	if name == "" {
		return fmt.Errorf("the confidential OIDC client secret file is required")
	}
	info, err := os.Stat(name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("the OIDC client secret must be a regular file")
	}
	data, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	cfg.ClientSecret = strings.TrimSpace(string(data))
	if cfg.ClientSecret == "" || len(cfg.ClientSecret) > 4096 {
		return fmt.Errorf("the OIDC client secret file is empty or too large")
	}
	lock, err := os.OpenFile(filepath.Join(dir, "server.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("one server process must own this data volume")
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	auth, err := control.NewAuth(ctx, s, cfg)
	cancel()
	if err != nil {
		return fmt.Errorf("OIDC provider discovery failed")
	}
	auth.BindLiveConfig(live.Read, verified.Settings)
	app := control.NewServer(s, auth, filepath.Join(dir, "spool"), env("CONTROL_WEB_DIR", "/opt/alloyium-control/web"))
	if err = control.CheckWeb(app.Web); err != nil {
		return err
	}
	server := &http.Server{Addr: verified.Settings.Listen, Handler: app.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16384}
	closed := make(chan os.Signal, 1)
	signal.Notify(closed, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-closed
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		server.Shutdown(ctx)
	}()
	slog.Info("control plane ready", "listen", server.Addr)
	err = server.ListenAndServe()
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}
