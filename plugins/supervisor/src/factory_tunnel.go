package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	factoryWSGUID          = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	factoryOpText          = 0x1
	factoryOpBinary        = 0x2
	factoryOpClose         = 0x8
	factoryOpPing          = 0x9
	factoryOpPong          = 0xA
	factoryMaxFramePayload = 64 << 20
)

type factoryWS struct {
	conn net.Conn
	r    *bufio.Reader
	wmu  sync.Mutex
}

func factoryDialWS(ctx context.Context, rawURL string, header http.Header) (*factoryWS, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	host := u.Host
	if u.Port() == "" {
		switch u.Scheme {
		case "wss", "https":
			host = net.JoinHostPort(u.Hostname(), "443")
		case "ws", "http":
			host = net.JoinHostPort(u.Hostname(), "80")
		default:
			return nil, fmt.Errorf("unsupported relay scheme %q", u.Scheme)
		}
	}
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	var conn net.Conn
	if u.Scheme == "wss" || u.Scheme == "https" {
		conn, err = (&tls.Dialer{NetDialer: dialer, Config: &tls.Config{ServerName: u.Hostname(), MinVersion: tls.VersionTLS12}}).DialContext(ctx, "tcp", host)
	} else {
		conn, err = dialer.DialContext(ctx, "tcp", host)
	}
	if err != nil {
		return nil, err
	}
	keyBytes := make([]byte, 16)
	if _, err := rand.Read(keyBytes); err != nil {
		conn.Close()
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(keyBytes)
	path := u.EscapedPath()
	if path == "" {
		path = "/"
	}
	if u.RawQuery != "" {
		path += "?" + u.RawQuery
	}
	var b strings.Builder
	fmt.Fprintf(&b, "GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n", path, u.Host, key)
	for k, vs := range header {
		for _, v := range vs {
			fmt.Fprintf(&b, "%s: %s\r\n", k, v)
		}
	}
	b.WriteString("\r\n")
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if _, err := io.WriteString(conn, b.String()); err != nil {
		conn.Close()
		return nil, err
	}
	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, &http.Request{Method: http.MethodGet})
	if err != nil {
		conn.Close()
		return nil, err
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		conn.Close()
		return nil, fmt.Errorf("relay refused the tunnel: HTTP %d %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	sum := sha1.Sum([]byte(key + factoryWSGUID))
	if resp.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]) {
		conn.Close()
		return nil, errors.New("relay sent an invalid WebSocket accept header")
	}
	_ = conn.SetDeadline(time.Time{})
	return &factoryWS{conn: conn, r: r}, nil
}

func (ws *factoryWS) writeFrame(op byte, payload []byte) error {
	ws.wmu.Lock()
	defer ws.wmu.Unlock()
	header := make([]byte, 0, 14)
	header = append(header, 0x80|op)
	n := len(payload)
	switch {
	case n < 126:
		header = append(header, 0x80|byte(n))
	case n <= 0xFFFF:
		header = append(header, 0x80|126, byte(n>>8), byte(n))
	default:
		header = append(header, 0x80|127)
		header = binary.BigEndian.AppendUint64(header, uint64(n))
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return err
	}
	header = append(header, mask[:]...)
	masked := make([]byte, n)
	for i, c := range payload {
		masked[i] = c ^ mask[i%4]
	}
	_, err := ws.conn.Write(append(header, masked...))
	return err
}

func (ws *factoryWS) readMessage() (op byte, payload []byte, err error) {
	var msgOp byte
	var msg []byte
	for {
		var h [2]byte
		if _, err := io.ReadFull(ws.r, h[:]); err != nil {
			return 0, nil, err
		}
		fin := h[0]&0x80 != 0
		frameOp := h[0] & 0x0F
		masked := h[1]&0x80 != 0
		length := uint64(h[1] & 0x7F)
		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(ws.r, ext[:]); err != nil {
				return 0, nil, err
			}
			length = uint64(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(ws.r, ext[:]); err != nil {
				return 0, nil, err
			}
			length = binary.BigEndian.Uint64(ext[:])
		}
		if length > factoryMaxFramePayload || uint64(len(msg))+length > factoryMaxFramePayload {
			return 0, nil, errors.New("relay frame too large")
		}
		var mask [4]byte
		if masked {
			if _, err := io.ReadFull(ws.r, mask[:]); err != nil {
				return 0, nil, err
			}
		}
		data := make([]byte, length)
		if _, err := io.ReadFull(ws.r, data); err != nil {
			return 0, nil, err
		}
		if masked {
			for i := range data {
				data[i] ^= mask[i%4]
			}
		}
		switch frameOp {
		case factoryOpPing:
			if err := ws.writeFrame(factoryOpPong, data); err != nil {
				return 0, nil, err
			}
			continue
		case factoryOpPong:
			continue
		case factoryOpClose:
			_ = ws.writeFrame(factoryOpClose, data)
			return factoryOpClose, data, io.EOF
		case 0x0:
			if msgOp == 0 {
				return 0, nil, errors.New("relay sent an unexpected continuation frame")
			}
		default:
			msgOp = frameOp
			msg = nil
		}
		msg = append(msg, data...)
		if fin {
			return msgOp, msg, nil
		}
	}
}

func (ws *factoryWS) Close() error {
	_ = ws.writeFrame(factoryOpClose, []byte{0x03, 0xE8})
	return ws.conn.Close()
}

var factoryRelayPathSuffix = regexp.MustCompile(`/v0/computer/[^/]+/[^/]+/?$`)

func factoryTunnelURL(relayClientURL, computerID string, port int) (string, error) {
	u, err := url.Parse(relayClientURL)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("invalid relay URL %q", relayClientURL)
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	base := strings.TrimRight(factoryRelayPathSuffix.ReplaceAllString(u.Path, ""), "/")
	u.Path = base + "/v0/computer/" + computerID + "/tunnel"
	u.RawPath = base + "/v0/computer/" + url.PathEscape(computerID) + "/tunnel"
	u.RawQuery = url.Values{"port": {strconv.Itoa(port)}}.Encode()
	u.Fragment = ""
	return u.String(), nil
}

func factoryRelayAuthFrame(token, orgID string) ([]byte, error) {
	frame := map[string]string{"method": "relay.authenticate"}
	if strings.HasPrefix(token, "fk-") {
		frame["apiKey"] = token
	} else {
		frame["token"] = token
		if orgID != "" {
			frame["activeOrganizationId"] = orgID
		}
	}
	return json.Marshal(frame)
}

func factoryAwaitRelayAuth(ws *factoryWS) error {
	for {
		op, data, err := ws.readMessage()
		if err != nil {
			return fmt.Errorf("relay closed during authentication: %w", err)
		}
		if op != factoryOpText {
			continue
		}
		var msg struct {
			Type      string `json:"type"`
			Message   string `json:"message"`
			Code      string `json:"code"`
			Retryable bool   `json:"retryable"`
		}
		if json.Unmarshal(data, &msg) != nil || msg.Type == "" {
			continue
		}
		if msg.Type == "relay.auth_ok" {
			return nil
		}
		if strings.HasPrefix(msg.Type, "relay.auth") || msg.Type == "error" {
			return fmt.Errorf("relay rejected authentication (%s %s): %s", msg.Type, msg.Code, msg.Message)
		}
	}
}

func openFactoryTunnel(ctx context.Context, c *factoryClient, computer string, port int) (*factoryWS, error) {
	comp, err := c.lookupComputer(ctx, computer)
	if err != nil {
		return nil, fmt.Errorf("look up Factory computer %q: %w", computer, err)
	}
	if comp.RelayClientURL == "" {
		return nil, fmt.Errorf("Factory computer %q has no relay URL yet (status %s)", comp.Name, comp.Status)
	}
	if _, err := c.restartComputer(ctx, comp.ID, ""); err != nil && factoryStatus(err) != http.StatusBadRequest {
		return nil, fmt.Errorf("resume Factory computer %q: %w", comp.Name, err)
	}
	target, err := factoryTunnelURL(comp.RelayClientURL, comp.ID, port)
	if err != nil {
		return nil, err
	}
	tok, org, err := c.credential(ctx)
	if err != nil {
		return nil, err
	}
	frame, err := factoryRelayAuthFrame(tok, org)
	if err != nil {
		return nil, err
	}
	var lastErr error
	for attempt := range 5 {
		if attempt > 0 {
			if err := c.sleep(ctx, 2*time.Second); err != nil {
				return nil, err
			}
		}
		dialCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		ws, err := factoryDialWS(dialCtx, target, http.Header{"User-Agent": {"omp-supervisor"}})
		cancel()
		if err != nil {
			lastErr = err
			continue
		}
		if err := ws.writeFrame(factoryOpText, frame); err != nil {
			ws.conn.Close()
			lastErr = err
			continue
		}
		_ = ws.conn.SetReadDeadline(time.Now().Add(60 * time.Second))
		err = factoryAwaitRelayAuth(ws)
		_ = ws.conn.SetReadDeadline(time.Time{})
		if err != nil {
			ws.conn.Close()
			lastErr = err
			continue
		}
		return ws, nil
	}
	return nil, lastErr
}

func pumpFactoryTunnel(ws *factoryWS, in io.Reader, out io.Writer) error {
	inDone := make(chan error, 1)
	outDone := make(chan error, 1)
	go func() {
		buf := make([]byte, 32<<10)
		for {
			n, err := in.Read(buf)
			if n > 0 {
				if werr := ws.writeFrame(factoryOpBinary, buf[:n]); werr != nil {
					inDone <- werr
					return
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = nil
				}
				inDone <- err
				return
			}
		}
	}()
	go func() {
		for {
			op, data, err := ws.readMessage()
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = nil
				}
				outDone <- err
				return
			}
			if op != factoryOpBinary {
				continue
			}
			if _, err := out.Write(data); err != nil {
				outDone <- err
				return
			}
		}
	}()
	keepalive := time.NewTicker(25 * time.Second)
	defer keepalive.Stop()
	for {
		select {
		case err := <-outDone:
			ws.conn.Close()
			return err
		case err := <-inDone:
			if err != nil {
				ws.conn.Close()
				return err
			}
			_ = ws.writeFrame(factoryOpClose, []byte{0x03, 0xE8})
			select {
			case err = <-outDone:
			case <-time.After(5 * time.Second):
			}
			ws.conn.Close()
			return err
		case <-keepalive.C:
			if err := ws.writeFrame(factoryOpPing, nil); err != nil {
				ws.conn.Close()
				return err
			}
		}
	}
}

func runFactoryTunnelCommand(args []string) int {
	port := 22
	var computer string
	for i := 0; i < len(args); i++ {
		switch a := args[i]; {
		case a == "--port" && i+1 < len(args):
			p, err := strconv.Atoi(args[i+1])
			if err != nil || p <= 0 || p > 65535 {
				fmt.Fprintf(os.Stderr, "factory-tunnel: invalid port %q\n", args[i+1])
				return 2
			}
			port = p
			i++
		case strings.HasPrefix(a, "-"):
			fmt.Fprintf(os.Stderr, "factory-tunnel: unknown option %s\n", a)
			return 2
		default:
			computer = a
		}
	}
	if computer == "" {
		fmt.Fprintln(os.Stderr, "usage: factory-tunnel [--port N] <computer name or id>")
		return 2
	}
	client := newFactoryClientFromEnv()
	if !client.configured() {
		fmt.Fprintln(os.Stderr, "factory-tunnel: set FACTORY_API_KEY or FACTORY_API_KEY_FILE")
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	ws, err := openFactoryTunnel(ctx, client, computer, port)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "factory-tunnel: %v\n", err)
		return 1
	}
	if err := pumpFactoryTunnel(ws, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "factory-tunnel: %v\n", err)
		return 1
	}
	return 0
}
