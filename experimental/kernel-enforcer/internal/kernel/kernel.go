// SPDX-License-Identifier: AGPL-3.0-only
package kernel

import (
	"bytes"
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"github.com/cilium/ebpf/ringbuf"
	"github.com/cilium/ebpf/rlimit"
	"golang.org/x/sys/unix"
)

// supportedKernelRelease is a build input for this disposable guest only.
//
//go:embed supported-kernel.txt
var supportedKernelRelease string

func checkKernelRelease(release string) error {
	if release != strings.TrimSpace(supportedKernelRelease) {
		return fmt.Errorf("unsupported VM kernel: %s", release)
	}
	return nil
}

const PathSize = 160

type Policy struct {
	Generation  uint64
	ExpiresNS   uint64
	AllowedIP   uint32
	AllowedPort uint32
	Workspace   [PathSize]byte
}

type Counters struct{ Decisions, Lost uint64 }

type Event struct {
	Sequence, Generation, Cgroup, MonoNS uint64
	PID, UID, Hook, Allowed, IP, Port    uint32
	Path                                 [PathSize]byte
}

type Runtime struct {
	Collection *ebpf.Collection
	Links      []link.Link
	Reader     *ringbuf.Reader
	Domain     string
	ID         uint64
	Pins       string
}

func Preflight() error {
	marker, err := os.ReadFile("/etc/alloyium-disposable-vm")
	if err != nil || !strings.HasPrefix(string(marker), "kernel-poc-") {
		return errors.New("refuse kernel load: disposable VM marker absent")
	}
	vendor, err := os.ReadFile("/sys/class/dmi/id/sys_vendor")
	if err != nil || !strings.Contains(string(vendor), "QEMU") {
		return errors.New("refuse kernel load: QEMU VM required")
	}
	var uts unix.Utsname
	if err := unix.Uname(&uts); err != nil {
		return err
	}
	release := strings.TrimRight(string(uts.Release[:]), "\x00")
	if err := checkKernelRelease(release); err != nil {
		return err
	}
	lsms, err := os.ReadFile("/sys/kernel/security/lsm")
	if err != nil || !strings.Contains(","+strings.TrimSpace(string(lsms))+",", ",bpf,") {
		return errors.New("BPF LSM absent from active VM LSM list")
	}
	if _, err := os.Stat("/sys/kernel/btf/vmlinux"); err != nil {
		return err
	}
	if _, err := os.Stat("/sys/fs/cgroup/cgroup.controllers"); err != nil {
		return err
	}
	return rlimit.RemoveMemlock()
}

func MonotonicNS() (uint64, error) {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return 0, err
	}
	return uint64(ts.Sec)*1e9 + uint64(ts.Nsec), nil
}

func New(object, domain string) (_ *Runtime, err error) {
	if err = Preflight(); err != nil {
		return nil, err
	}
	if filepath.Dir(domain) != "/sys/fs/cgroup" || !strings.HasPrefix(filepath.Base(domain), "alloyium-poc-") {
		return nil, errors.New("domain must be a fresh root-level POC cgroup")
	}
	if err = os.Mkdir(domain, 0700); err != nil {
		return nil, err
	}
	r := &Runtime{Domain: domain}
	defer func() {
		if err != nil {
			r.Close()
		}
	}()
	var st syscall.Stat_t
	if err = syscall.Stat(domain, &st); err != nil {
		return nil, err
	}
	r.ID = st.Ino // Explicitly checked against kernel events in the acceptance run.
	spec, err := ebpf.LoadCollectionSpec(object)
	if err != nil {
		return nil, err
	}
	r.Collection, err = ebpf.NewCollection(spec)
	if err != nil {
		return nil, fmt.Errorf("load BPF: %w", err)
	}
	if err = r.Install(Policy{}); err != nil {
		return nil, err
	}
	l, err := link.AttachLSM(link.LSMOptions{Program: r.Collection.Programs["write_open"]})
	if err != nil {
		return nil, err
	}
	r.Links = append(r.Links, l)
	for _, name := range []string{"connect4", "connect6"} {
		attach := ebpf.AttachCGroupInet4Connect
		if name == "connect6" {
			attach = ebpf.AttachCGroupInet6Connect
		}
		l, err = link.AttachCgroup(link.CgroupOptions{Path: domain, Attach: attach, Program: r.Collection.Programs[name]})
		if err != nil {
			return nil, err
		}
		r.Links = append(r.Links, l)
	}
	r.Reader, err = ringbuf.NewReader(r.Collection.Maps["events"])
	if err != nil {
		return nil, err
	}
	// Pins retain both objects and attachments if the enforcer exits abruptly.
	pins := filepath.Join("/sys/fs/bpf", filepath.Base(domain))
	if err = os.Mkdir(pins, 0700); err != nil {
		return nil, err
	}
	r.Pins = pins
	for name, m := range r.Collection.Maps {
		if err = m.Pin(filepath.Join(r.Pins, name)); err != nil {
			return nil, err
		}
	}
	for i, l := range r.Links {
		if err = l.Pin(filepath.Join(r.Pins, fmt.Sprintf("link-%d", i))); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (r *Runtime) Install(p Policy) error {
	return r.Collection.Maps["policies"].Update(r.ID, p, ebpf.UpdateAny)
}
func (r *Runtime) Move(pid int) error {
	return os.WriteFile(filepath.Join(r.Domain, "cgroup.procs"), []byte(fmt.Sprint(pid)), 0600)
}
func (r *Runtime) Counters() (Counters, error) {
	var value Counters
	err := r.Collection.Maps["stats"].Lookup(uint32(0), &value)
	return value, err
}

func (r *Runtime) Drain() ([]Event, error) {
	r.Reader.SetDeadline(time.Now().Add(time.Second))
	var events []Event
	for {
		record, err := r.Reader.Read()
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return events, nil
		}
		if err != nil {
			return nil, err
		}
		var event Event
		if err = binary.Read(bytes.NewReader(record.RawSample), binary.LittleEndian, &event); err != nil {
			return nil, err
		}
		events = append(events, event)
		if len(events) > 10000 {
			return nil, errors.New("audit event limit exceeded")
		}
	}
}

func (r *Runtime) Close() error {
	if r.Domain == "" {
		return nil
	}
	// Dispose all descendants before removing policy or attachments.
	if r.Domain != "" {
		if err := os.WriteFile(filepath.Join(r.Domain, "cgroup.kill"), []byte("1"), 0600); err != nil {
			return err
		}
		empty := false
		for i := 0; i < 100; i++ {
			state, err := os.ReadFile(filepath.Join(r.Domain, "cgroup.events"))
			if err != nil {
				return err
			}
			if strings.Contains(string(state), "populated 0") {
				empty = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !empty {
			return errors.New("cleanup retains enforcement: managed domain remains populated")
		}
	}
	if r.Reader != nil {
		r.Reader.Close()
	}
	if r.Pins != "" {
		entries, err := os.ReadDir(r.Pins)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		for _, e := range entries {
			if err = os.Remove(filepath.Join(r.Pins, e.Name())); err != nil {
				return err
			}
		}
		if err = os.Remove(r.Pins); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	for _, l := range r.Links {
		l.Close()
	}
	if r.Collection != nil {
		r.Collection.Close()
	}
	if err := os.Remove(r.Domain); err != nil {
		return err
	}
	r.Domain = ""
	r.Pins = ""
	r.Collection = nil
	r.Reader = nil
	r.Links = nil
	return nil
}

func Recover(domain string) (*Runtime, error) {
	if err := Preflight(); err != nil {
		return nil, err
	}
	if filepath.Dir(domain) != "/sys/fs/cgroup" || !strings.HasPrefix(filepath.Base(domain), "alloyium-poc-") {
		return nil, errors.New("invalid recovery domain")
	}
	var st syscall.Stat_t
	if err := syscall.Stat(domain, &st); err != nil {
		return nil, err
	}
	r := &Runtime{Domain: domain, ID: st.Ino, Pins: filepath.Join("/sys/fs/bpf", filepath.Base(domain)), Collection: &ebpf.Collection{Maps: map[string]*ebpf.Map{}}}
	for _, name := range []string{"policies", "stats", "events"} {
		m, err := ebpf.LoadPinnedMap(filepath.Join(r.Pins, name), nil)
		if err != nil {
			r.Collection.Close()
			return nil, err
		}
		r.Collection.Maps[name] = m
	}
	reader, err := ringbuf.NewReader(r.Collection.Maps["events"])
	if err != nil {
		r.Collection.Close()
		return nil, err
	}
	r.Reader = reader
	return r, nil
}
