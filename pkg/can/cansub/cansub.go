// Package cansub drives the CSS Electronics CANsub.2 and CANsub.4 (USB or
// Ethernet) through the device's REST and WebSocket API, without a vendor
// driver. Importing the package registers the "cansub" interface.
//
// The channel is the device address, `<id>-usb.local`, `<id>-eth.local` or an
// IPv4 address, optionally followed by `@<channel>` (default 1, i.e. CAN1),
// e.g. "192.168.1.10@2". The device is verified against the CANsub root
// certificate; when connecting by IP address only the certificate chain can
// be checked, as the device certificate names its hostnames.
//
// Connect configures the channel over REST (bit timing from the bit rate,
// accept-all filters) and connects the channel WebSocket, which opens the CAN
// channel. Disconnect discards frames the device could not transmit (no other
// node on the bus) and closes the channel.
package cansub

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	canopen "github.com/samsamfire/gocanopen/v2"
	can "github.com/samsamfire/gocanopen/v2/pkg/can"
)

func init() {
	can.RegisterInterface("cansub", NewBus)
}

const (
	apiVersion = "05.00"
	netTimeout = 3 * time.Second
	closeDrain = 250 * time.Millisecond // before queued frames are discarded on Disconnect
	// keepAlive detects a dead link (pulled cable): the device answers no
	// WebSocket pings, so TCP keepalive stands in for them.
	keepAlive = 5 * time.Second
)

var (
	ErrArgs         = errors.New("cansub: expecting interface, channel and bitrate (int, bit/s) as arguments")
	ErrNotConnected = errors.New("cansub: not connected")
)

// rootCert is the CANsub root certificate (also in the CANsub documentation).
const rootCert = `-----BEGIN CERTIFICATE-----
MIIBkDCCATegAwIBAgIUXNdJNtJWKeOF1jo//9d5b4ogt8MwCgYIKoZIzj0EAwIw
FjEUMBIGA1UEAwwLQ0FOc3ViIHJvb3QwHhcNMjYwNDIxMDQ1NDQwWhcNNDYwNDE2
MDQ1NDQwWjAWMRQwEgYDVQQDDAtDQU5zdWIgcm9vdDBZMBMGByqGSM49AgEGCCqG
SM49AwEHA0IABE/d9+b3ev4iv6R2K75IE+V+6Tiy7F0FZCOfh/XgcUDrHjGRFdG1
HM7g77ca+yBXebiZOLAhSaDgVghdF4nCLy6jYzBhMB0GA1UdDgQWBBQLrD8RSEnY
1TuXPi9/acQRBcMD9zAfBgNVHSMEGDAWgBQLrD8RSEnY1TuXPi9/acQRBcMD9zAP
BgNVHRMBAf8EBTADAQH/MA4GA1UdDwEB/wQEAwICBDAKBggqhkjOPQQDAgNHADBE
AiAknEW1MJy1PUO5I8T94ruNSqoFJ0aqrBXM8qBSEmWYhQIgc1wRS3jTucldvwKZ
yXf3o3Cmm+ebthFrKw7Bk5LtbkY=
-----END CERTIFICATE-----
`

// roots verifies the device; tests replace it.
var roots = func() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM([]byte(rootCert))
	return pool
}()

// Bus is one channel of a CSS Electronics CANsub.
type Bus struct {
	logger  *slog.Logger
	host    string // hostname or IP, with ":port" if not 443
	channel int

	connMu   sync.Mutex // serializes Connect and Disconnect, guards the fields below
	http     *http.Client
	readDone chan struct{}
	closing  chan struct{}

	mu    sync.Mutex // guards ws and txBuf, Send holds it while writing
	ws    *websocket.Conn
	txBuf []byte // Send's encoded frame, reused

	rxMu       sync.Mutex
	rxCallback canopen.FrameListener
}

// NewBus returns a bus for `<address>[@<channel>]`. It does not connect;
// Connect does.
func NewBus(channel string) (canopen.Bus, error) {
	address, ch, found := strings.Cut(channel, "@")
	if address == "" {
		return nil, errors.New("cansub: no device address, set the channel to <address>[@<channel>]")
	}
	n := 1
	if found {
		var err error
		if n, err = strconv.Atoi(ch); err != nil || n < 1 {
			return nil, fmt.Errorf("cansub: invalid channel %q", ch)
		}
	}
	return &Bus{logger: slog.Default(), host: address, channel: n}, nil
}

// tlsConfig verifies the device against roots. The device certificate names
// <id>-usb.local and <id>-eth.local, so for an IP address only the chain is
// verified.
func tlsConfig(host string) *tls.Config {
	if net.ParseIP(host) == nil {
		return &tls.Config{RootCAs: roots, ServerName: host, MinVersion: tls.VersionTLS12}
	}
	return &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // replaced by VerifyConnection
		VerifyConnection: func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("cansub: no device certificate")
			}
			intermediates := x509.NewCertPool()
			for _, c := range cs.PeerCertificates[1:] {
				intermediates.AddCert(c)
			}
			_, err := cs.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates})
			return err
		},
	}
}

// Connect opens the channel, args are the interface, channel and bit rate
// (int, bit/s) given to [network.Network.Connect].
func (b *Bus) Connect(args ...any) error {
	if len(args) < 3 {
		return ErrArgs
	}
	bitrate, ok := args[2].(int)
	if !ok {
		return ErrArgs
	}
	nominal, err := nominalTiming(float64(bitrate))
	if err != nil {
		return err
	}
	b.connMu.Lock()
	defer b.connMu.Unlock()
	if b.closing != nil {
		return errors.New("cansub: already connected")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*netTimeout)
	defer cancel()

	hostname, port, err := net.SplitHostPort(b.host)
	if err != nil {
		hostname, port = b.host, "443"
	}
	// Resolve once: mDNS (.local) lookups can be slow.
	ips, err := net.DefaultResolver.LookupIP(ctx, "ip4", hostname)
	if err != nil {
		return fmt.Errorf("cansub: resolve %s: %w", hostname, err)
	}
	ipAddr := net.JoinHostPort(ips[0].String(), port)
	dialer := &net.Dialer{Timeout: netTimeout, KeepAlive: keepAlive}
	dial := func(ctx context.Context, network, _ string) (net.Conn, error) {
		return dialer.DialContext(ctx, network, ipAddr)
	}
	tlsCfg := tlsConfig(hostname)
	b.http = &http.Client{
		Timeout:   netTimeout,
		Transport: &http.Transport{DialContext: dial, TLSClientConfig: tlsCfg},
	}

	if err := b.configure(ctx, nominal); err != nil {
		b.http.CloseIdleConnections()
		return err
	}

	wsDialer := websocket.Dialer{NetDialContext: dial, TLSClientConfig: tlsCfg, HandshakeTimeout: netTimeout}
	ws, _, err := wsDialer.DialContext(ctx, fmt.Sprintf("wss://%s/api/can/%d/ws", b.host, b.channel), nil)
	if err != nil {
		b.http.CloseIdleConnections()
		return fmt.Errorf("cansub: open channel %d: %w", b.channel, err)
	}
	b.readDone = make(chan struct{})
	b.closing = make(chan struct{})
	b.mu.Lock()
	b.ws = ws
	b.mu.Unlock()
	b.logger.Info("cansub channel open", "host", b.host, "channel", b.channel, "bitrate", bitrate)
	go b.readLoop(ws, b.readDone, b.closing)
	return nil
}

// configure checks the API version and that the channel is free, replaces
// filters and periodic transmissions left by a previous client and sets the
// bit timing.
func (b *Bus) configure(ctx context.Context, nominal timing) error {
	var version string
	if err := b.api(ctx, http.MethodGet, "/version", nil, &version); err != nil {
		return err
	}
	if version != apiVersion { // major.minor: the API can change between minor versions
		return fmt.Errorf("cansub: unsupported API version %q (need %s)", version, apiVersion)
	}
	ch := fmt.Sprintf("/can/%d", b.channel)
	var status struct{ State string }
	if err := b.api(ctx, http.MethodGet, ch, nil, &status); err != nil {
		return err
	}
	if status.State != "stopped" {
		return fmt.Errorf("cansub: channel %d cannot be opened (state: %s), is another client connected?", b.channel, status.State)
	}

	for _, kind := range []string{"filter", "transmit"} {
		var ids []int
		if err := b.api(ctx, http.MethodGet, ch+"/"+kind, nil, &ids); err != nil {
			return err
		}
		for _, id := range ids {
			if err := b.api(ctx, http.MethodDelete, fmt.Sprintf("%s/%s/%d", ch, kind, id), nil, nil); err != nil {
				return err
			}
		}
	}
	type filter struct {
		Extended bool   `json:"is_extended"`
		Range    bool   `json:"is_range"`
		F1       uint32 `json:"f1"`
		F2       uint32 `json:"f2"`
	}
	for _, f := range []filter{{}, {Extended: true}} { // accept all
		if err := b.api(ctx, http.MethodPost, ch+"/filter", f, nil); err != nil {
			return err
		}
	}

	phy := map[string]any{
		"listen_only":   false,
		"auto_reset":    true,
		"error_frames":  false,
		"tx_ack_frames": false,
		"timing":        nominal,
		"timing_data":   dataTiming,
	}
	return b.api(ctx, http.MethodPut, ch+"/phy", phy, nil)
}

// api performs a REST request under /api, decoding a JSON reply into out.
func (b *Bus) api(ctx context.Context, method, path string, body, out any) error {
	var r io.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(buf)
	}
	req, err := http.NewRequestWithContext(ctx, method, "https://"+b.host+"/api"+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := b.http.Do(req)
	if err != nil {
		return fmt.Errorf("cansub: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("cansub: %s %s: %s", method, path, resp.Status)
	}
	if out == nil {
		_, err = io.Copy(io.Discard, resp.Body)
		return err
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("cansub: %s %s: %w", method, path, err)
	}
	return nil
}

func (b *Bus) readLoop(ws *websocket.Conn, done, closing chan struct{}) {
	defer close(done)
	var dec decoder
	deliver := func(f canopen.Frame) {
		b.rxMu.Lock()
		callback := b.rxCallback
		b.rxMu.Unlock()
		if callback != nil {
			callback.Handle(f)
		}
	}
	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			select {
			case <-closing: // our close was confirmed (or aborted)
			default:
				b.logger.Error("cansub channel closed", "channel", b.channel, "err", err)
			}
			return
		}
		if err := dec.decode(data, deliver); err != nil {
			b.logger.Warn("cansub", "err", err)
		}
	}
}

// Send queues one frame on the device, which transmits it on the bus.
func (b *Bus) Send(frame canopen.Frame) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ws == nil {
		return ErrNotConnected
	}
	b.ws.SetWriteDeadline(time.Now().Add(netTimeout))
	b.txBuf = appendHDLC(b.txBuf[:0], frame)
	if err := b.ws.WriteMessage(websocket.BinaryMessage, b.txBuf); err != nil {
		return fmt.Errorf("cansub: send: %w", err)
	}
	return nil
}

func (b *Bus) Subscribe(callback canopen.FrameListener) error {
	b.rxMu.Lock()
	defer b.rxMu.Unlock()
	b.rxCallback = callback
	return nil
}

// Disconnect closes the channel. Frames still queued on the device after
// closeDrain cannot be transmitted (no other node on the bus) and are
// discarded.
func (b *Bus) Disconnect() error {
	b.connMu.Lock()
	defer b.connMu.Unlock()
	if b.closing == nil {
		return nil
	}
	// A Send from a frame handler must not wait for the reception goroutine
	// to end: it gets ErrNotConnected from now on.
	b.mu.Lock()
	ws := b.ws
	b.ws = nil
	b.mu.Unlock()
	defer b.http.CloseIdleConnections()
	close(b.closing)
	b.closing = nil
	msg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
	if err := ws.WriteControl(websocket.CloseMessage, msg, time.Now().Add(netTimeout)); err == nil {
		select {
		case <-b.readDone:
		case <-time.After(closeDrain):
			ctx, cancel := context.WithTimeout(context.Background(), netTimeout)
			b.api(ctx, http.MethodDelete, fmt.Sprintf("/can/%d/ws", b.channel), nil, nil)
			cancel()
			select {
			case <-b.readDone:
			case <-time.After(netTimeout):
			}
		}
	}
	err := ws.Close()
	<-b.readDone
	return err
}
