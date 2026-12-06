package cansub

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	canopen "github.com/samsamfire/gocanopen/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test vectors (TV-nn) from the CANsub WebSocket API documentation.
func unhex(tb testing.TB, s string) []byte {
	tb.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	require.NoError(tb, err)
	return b
}

func frame(id uint32, data ...byte) canopen.Frame {
	f := canopen.NewFrame(id, 0, uint8(len(data)))
	copy(f.Data[:], data)
	return f
}

const (
	tv12Frame1 = "7E 00 00 00 00 00 00 01 00 01 01 35 2A 0E C4 7E"
	tv12Frame2 = "7E 00 00 00 00 00 00 01 00 02 02 87 0E 0C BD 7E"
	tv12Frame3 = "7E 00 00 00 00 00 00 01 00 03 03 E9 12 0D 6A 7E"
)

func TestDecode(t *testing.T) {
	f1, f2, f3 := frame(1, 1), frame(2, 2), frame(3, 3)
	for _, tt := range []struct {
		name   string
		chunks []string
		want   []canopen.Frame
	}{
		{"TV-02 extended", []string{"7E 39 5D 18 27 C0 00 01 9F FF FF FF 00 82 83 9F 92 7E"},
			[]canopen.Frame{frame(0x1FFFFFFF|canopen.CanEffFlag, 0)}},
		{"TV-03 remote", []string{"7E 00 00 00 00 00 00 48 00 01 EF 87 F8 40 7E"},
			[]canopen.Frame{canopen.NewFrame(1|canopen.CanRtrFlag, 0, 8)}},
		{"TV-04 FD skipped", []string{"7E 00 00 00 00 00 00 81 00 01 00 AF 74 88 69 7E"}, nil},
		{"TV-08 TX acknowledgement skipped", []string{"7E 00 00 00 00 00 00 11 00 01 00 12 34 69 CD 7E"}, nil},
		{"TV-10 split", []string{"7E", "00 00 00 00 00 00", "01", "00 01", "00", "42 2D 3E 52", "7E"},
			[]canopen.Frame{frame(1, 0)}},
		{"TV-12 several frames", []string{tv12Frame1 + tv12Frame2 + tv12Frame3}, []canopen.Frame{f1, f2, f3}},
		{"TV-13 + TV-15 garbage and bad CRC", []string{
			"01 02 03 04 05 7E 00 00 00 00 00 00 01 00 01 00 42 2D 3E 52 7E",
			"7E 00 00 00 00 00 00 01 00 01 01 35 2A 0E C4 7E 7E 00 00 00 00 00 00 01 00 02 02 00 00 00 00 7E 7E 00 00 00 00 00 00 01 00 03 03 E9 12 0D 6A 7E"},
			[]canopen.Frame{frame(1, 0), f1, f3}},
		{"TV-17 stuffed CRC", []string{"7E 00 00 00 00 2A D1 01 00 01 01 27 88 7D 5E 7D 5D 7E"}, []canopen.Frame{f1}},
		{"TV-18 truncated record", []string{"7E 00 00 00 00 00 00 01 00 01 01 00 00 00 00 00 00 02 00 02 02 BE C0 22 71 7E " + tv12Frame3},
			[]canopen.Frame{f1, f3}},
		{"TV-20 error frame", []string{"7E 00 00 00 00 00 00 20 00 00 00 00 00 00 01 00 01 00 EE D4 28 4E 7E"},
			[]canopen.Frame{frame(1, 0)}},
		{"stray flag before frames", []string{"7E", tv12Frame1 + tv12Frame2 + tv12Frame3}, []canopen.Frame{f1, f2, f3}},
		{"frames sharing one flag", []string{tv12Frame1 + strings.TrimPrefix(tv12Frame2, "7E ")}, []canopen.Frame{f1, f2}},
	} {
		var d decoder
		var got []canopen.Frame
		for _, c := range tt.chunks {
			d.decode(unhex(t, c), func(f canopen.Frame) { got = append(got, f) })
		}
		assert.Equal(t, tt.want, got, tt.name)
	}
}

func TestAppendHDLC(t *testing.T) {
	for _, tt := range []struct {
		name string
		f    canopen.Frame
		want string
	}{
		{"TV-03 remote", canopen.NewFrame(1|canopen.CanRtrFlag, 0, 8), "7E 00 00 00 00 00 00 48 00 01 EF 87 F8 40 7E"},
		{"TV-09", frame(1, 0), "7E 00 00 00 00 00 00 01 00 01 00 42 2D 3E 52 7E"},
		{"TV-16 stuffing", frame(1, 0x7E, 0x7E, 0x7E, 0x7E, 0x7D, 0x7D, 0x7D, 0x7D),
			"7E 00 00 00 00 00 00 08 00 01 7D 5E 7D 5E 7D 5E 7D 5E 7D 5D 7D 5D 7D 5D 7D 5D 67 49 97 08 7E"},
	} {
		if got := appendHDLC(nil, tt.f); !bytes.Equal(got, unhex(t, tt.want)) {
			t.Errorf("%s: encoded % X", tt.name, got)
		}
	}
}

func TestRoundTrip(t *testing.T) {
	for _, f := range []canopen.Frame{
		frame(0x1FFFFFFF|canopen.CanEffFlag, 0),
		frame(0x18FF00F1|canopen.CanEffFlag, 1, 2, 3, 4, 5, 6, 7, 8),
		canopen.NewFrame(0x701|canopen.CanRtrFlag, 0, 1),
		frame(0x7FF),
	} {
		var d decoder
		var got []canopen.Frame
		d.decode(appendHDLC(nil, f), func(f canopen.Frame) { got = append(got, f) })
		assert.Equal(t, []canopen.Frame{f}, got)
	}
}

func TestNominalTiming(t *testing.T) {
	for _, tt := range []struct {
		rate float64
		want timing
	}{
		{1_000_000, timing{1, 63, 16, 4}},
		{500_000, timing{2, 63, 16, 4}},
		{250_000, timing{4, 63, 16, 4}},
		{125_000, timing{8, 63, 16, 4}},
		{50_000, timing{20, 63, 16, 4}},
		{10_000, timing{100, 63, 16, 4}},
	} {
		got, err := nominalTiming(tt.rate)
		assert.NoError(t, err)
		assert.Equal(t, tt.want, got, tt.rate)
	}
	_, err := nominalTiming(0)
	assert.Error(t, err)
}

func TestNewBus(t *testing.T) {
	for channel, want := range map[string]int{"192.168.1.10": 1, "aabbccdd-eth.local@2": 2} {
		bus, err := NewBus(channel)
		require.NoError(t, err)
		assert.Equal(t, want, bus.(*Bus).channel)
	}
	for _, channel := range []string{"", "@1", "192.168.1.10@0", "192.168.1.10@x"} {
		_, err := NewBus(channel)
		assert.Error(t, err, channel)
	}
}

// fakeDevice serves the REST calls and channel WebSocket of a CANsub.
type fakeDevice struct {
	version string // default apiVersion

	mu       sync.Mutex
	requests []string
	phy      map[string]any
	received []canopen.Frame
}

func (d *fakeDevice) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	d.requests = append(d.requests, r.Method+" "+r.URL.Path)
	d.mu.Unlock()
	reply := func(v any) { json.NewEncoder(w).Encode(v) }
	switch r.Method + " " + r.URL.Path {
	case "GET /api/version":
		version := d.version
		if version == "" {
			version = apiVersion
		}
		reply(version)
	case "GET /api/can/2":
		reply(map[string]any{"state": "stopped"})
	case "GET /api/can/2/filter":
		reply([]int{1, 2})
	case "GET /api/can/2/transmit":
		reply([]int{})
	case "PUT /api/can/2/phy":
		d.mu.Lock()
		json.NewDecoder(r.Body).Decode(&d.phy)
		d.mu.Unlock()
	case "GET /api/can/2/ws":
		d.serveWS(w, r)
	default:
		if r.Method != http.MethodDelete && r.Method != http.MethodPost {
			http.NotFound(w, r)
		}
	}
}

// serveWS sends four frames (TV-11, split over two messages) once the first
// frame from the client is received, and records the frames received.
func (d *fakeDevice) serveWS(w http.ResponseWriter, r *http.Request) {
	ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer ws.Close()
	tv11 := []byte{0x7E, 0, 0, 0, 0, 0, 0, 0x01, 0x00, 0x01, 0x01, 0, 0, 0, 0, 0, 0, 0x01, 0x00, 0x02, 0x02,
		0, 0, 0, 0, 0, 0, 0x01, 0x00, 0x03, 0x03, 0, 0, 0, 0, 0, 0, 0x01, 0x00, 0x04, 0x04, 0xD1, 0x2C, 0x1F, 0xD9, 0x7E}
	var dec decoder
	for first := true; ; first = false {
		_, data, err := ws.ReadMessage()
		if err != nil {
			return // the close is echoed by gorilla's default close handler
		}
		d.mu.Lock()
		dec.decode(data, func(f canopen.Frame) { d.received = append(d.received, f) })
		d.mu.Unlock()
		if first {
			ws.WriteMessage(websocket.BinaryMessage, tv11[:20])
			ws.WriteMessage(websocket.BinaryMessage, tv11[20:])
		}
	}
}

// connectFake connects a bus to a fake device; conns counts the device's open
// HTTP connections.
func connectFake(t *testing.T, dev *fakeDevice) (bus *Bus, conns func() int, err error) {
	t.Helper()
	srv := httptest.NewUnstartedServer(dev)
	var mu sync.Mutex
	open := map[net.Conn]bool{}
	srv.Config.ConnState = func(c net.Conn, s http.ConnState) {
		mu.Lock()
		defer mu.Unlock()
		switch s {
		case http.StateNew:
			open[c] = true
		case http.StateClosed, http.StateHijacked: // the WebSocket leaves the server's tracking
			delete(open, c)
		}
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	saved := roots
	roots = srv.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	t.Cleanup(func() { roots = saved })

	// 127.0.0.1:port: chain-only verification
	b, err := NewBus(strings.TrimPrefix(srv.URL, "https://") + "@2")
	require.NoError(t, err)
	conns = func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(open)
	}
	return b.(*Bus), conns, b.Connect("cansub", "", 500_000)
}

// replier answers every received frame with a frame sent from the handler.
type replier struct {
	bus      *Bus
	received chan canopen.Frame
}

func (r *replier) Handle(f canopen.Frame) {
	r.bus.Send(frame(0x580+f.ID, f.Data[0]))
	r.received <- f
}

func TestConnectSendReceiveDisconnect(t *testing.T) {
	dev := &fakeDevice{}
	bus, conns, err := connectFake(t, dev)
	require.NoError(t, err)
	r := &replier{bus: bus, received: make(chan canopen.Frame, 8)}
	require.NoError(t, bus.Subscribe(r))
	sent := frame(0x601, 0x40, 0x08, 0x10, 0x00)
	require.NoError(t, bus.Send(sent))
	for i := uint32(1); i <= 4; i++ {
		select {
		case f := <-r.received:
			assert.Equal(t, frame(i, byte(i)), f)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for frames")
		}
	}
	require.NoError(t, bus.Disconnect())
	assert.ErrorIs(t, bus.Send(sent), ErrNotConnected)

	dev.mu.Lock()
	defer dev.mu.Unlock()
	assert.Equal(t, []canopen.Frame{sent, frame(0x581, 1), frame(0x582, 2), frame(0x583, 3), frame(0x584, 4)}, dev.received)
	assert.Equal(t, "GET /api/version, GET /api/can/2, GET /api/can/2/filter, DELETE /api/can/2/filter/1, DELETE /api/can/2/filter/2, "+
		"GET /api/can/2/transmit, POST /api/can/2/filter, POST /api/can/2/filter, PUT /api/can/2/phy, GET /api/can/2/ws",
		strings.Join(dev.requests, ", "))
	timing := dev.phy["timing"].(map[string]any)
	assert.Equal(t, 2.0, timing["brp"])
	assert.Equal(t, 63.0, timing["seg1"])
	waitConns(t, conns, 0)
}

// A frame handler sending while Disconnect waits for the reception goroutine
// must not block it.
func TestDisconnectWhileHandlerSends(t *testing.T) {
	bus, conns, err := connectFake(t, &fakeDevice{})
	require.NoError(t, err)
	r := &replier{bus: bus, received: make(chan canopen.Frame)} // unbuffered: the handler blocks
	require.NoError(t, bus.Subscribe(r))
	require.NoError(t, bus.Send(frame(0x601, 0)))
	<-r.received
	done := make(chan error)
	go func() { done <- bus.Disconnect() }()
	go func() {
		for range r.received {
		}
	}()
	select {
	case err := <-done:
		assert.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Disconnect blocked")
	}
	close(r.received)
	waitConns(t, conns, 0)
}

func TestReconnectLeavesNoConnections(t *testing.T) {
	bus, conns, err := connectFake(t, &fakeDevice{})
	require.NoError(t, err)
	for i := 0; i < 4; i++ {
		require.NoError(t, bus.Disconnect())
		require.NoError(t, bus.Connect("cansub", "", 250_000))
	}
	require.NoError(t, bus.Disconnect())
	require.NoError(t, bus.Disconnect())
	waitConns(t, conns, 0)
}

func waitConns(t *testing.T, conns func() int, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for conns() != want && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	assert.Equal(t, want, conns(), "connections open on the device")
}

func TestAPIVersion(t *testing.T) {
	for _, v := range []string{"05.01", "06.00"} {
		_, _, err := connectFake(t, &fakeDevice{version: v})
		assert.ErrorContains(t, err, v)
	}
}

func TestConnectArgs(t *testing.T) {
	bus, err := NewBus("127.0.0.1@1")
	require.NoError(t, err)
	assert.ErrorIs(t, bus.Connect(), ErrArgs)
	assert.ErrorIs(t, bus.Connect("cansub", "127.0.0.1@1", "500k"), ErrArgs)
	assert.Error(t, bus.Connect("cansub", "127.0.0.1@1", 0))
}
