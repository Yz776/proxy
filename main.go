// ULTIMATE UNIVERSAL HYBRID PROXY — native Go port (stdlib only).
// Ports the Bun/Node.js index.js: HTTP(S) forward proxy with bypass engine,
// CONNECT tunneling, SOCKS5 server, and WebSocket tunneling.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const configHTTPPort = 11560
const configSocksPort = 1080
const configHost = "0.0.0.0"

func main() {
	log.SetFlags(log.LstdFlags)

	engine := newBypassEngine()
	proxy := &httpProxy{engine: engine}

	// Plain handler (not ServeMux): mux canonicalizes CONNECT's authority-form
	// URI (host:port) as a path and returns 404 before we can tunnel.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodConnect:
			handleHTTPSTunnel(w, r)
		case strings.HasPrefix(r.URL.Path, "/ws://") || strings.HasPrefix(r.URL.Path, "/wss://"):
			tURL := strings.TrimPrefix(r.URL.Path, "/") + r.URL.RawQuery
			handleWebSocketTunnel(w, r, tURL)
		case r.URL.IsAbs():
			proxy.handle(w, r, r.URL.String(), 0)
		default:
			fmt.Fprintf(w, "🛡️ ULTIMATE PROXY (GO)\nHTTP/S: %d\nSOCKS5: %d\nBypass: Active\n", configHTTPPort, configSocksPort)
		}
	})

	httpServer := &http.Server{Addr: fmt.Sprintf("%s:%d", configHost, configHTTPPort), Handler: handler}
	// Anti-crash equivalent: never let the servers die on panics inside handlers.
	httpServer.ReadHeaderTimeout = 30 * time.Second

	go func() {
		log.Printf("[GO] HTTP Proxy on %d", configHTTPPort)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[SAFE] http server: %v", err)
		}
	}()

	socksAddr := fmt.Sprintf("%s:%d", configHost, configSocksPort)
	socksListener, err := net.Listen("tcp", socksAddr)
	if err != nil {
		log.Fatalf("[SAFE] socks listen: %v", err)
	}
	go func() {
		log.Printf("[GO] SOCKS5 on %d", configSocksPort)
		for {
			conn, err := socksListener.Accept()
			if err != nil {
				log.Printf("[SAFE] socks accept: %v", err)
				continue
			}
			go handleSocks5Conn(conn)
		}
	}()

	log.Printf(`
╔═══════════════════════════════════════════════╗
║   🛡️  ULTIMATE BYPASS PROXY SERVER            ║
╠═══════════════════════════════════════════════╣
║ Runtime  : GO (Native, stdlib only)           ║
║ HTTP/S   : http://%s:%d               ║
║ SOCKS5   : socks5://%s:%d             ║
║ Features : CF Bypass, Auto-Retry, Anti-Crash  ║
╚═══════════════════════════════════════════════╝`, configHost, configHTTPPort, configHost, configSocksPort)

	select {} // block forever; servers run in goroutines
}

// ============================================================
// Bypass engine
// ============================================================

type fingerprint struct {
	ua     string
	sec    string
	plat   string
	mobile string
}

var fingerprints = []fingerprint{
	{ua: "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
		sec: `"Not A(Brand";v="99", "Google Chrome";v="121", "Chromium";v="121"`, plat: `"Windows"`, mobile: "?0"},
	{ua: "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36",
		sec: `"Not A(Brand";v="99", "Google Chrome";v="121", "Chromium";v="121"`, plat: `"macOS"`, mobile: "?0"},
	{ua: "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:122.0) Gecko/20100101 Firefox/122.0",
		sec: "null", plat: `"Windows"`, mobile: "?0"},
}

type bypassEngine struct {
	mu          sync.Mutex
	cookieCache map[string]string
	sessionSeed string
}

func newBypassEngine() *bypassEngine {
	seed := make([]byte, 8)
	_, _ = rand.Read(seed)
	e := &bypassEngine{
		cookieCache: make(map[string]string),
		sessionSeed: hex.EncodeToString(seed),
	}
	go func() {
		for {
			time.Sleep(5 * time.Minute)
			e.mu.Lock()
			e.cookieCache = make(map[string]string)
			e.mu.Unlock()
		}
	}()
	return e
}

func (e *bypassEngine) canvasHash() string {
	h := sha256.Sum256([]byte("Canvas_Simulator_" + e.sessionSeed + "_1440x900"))
	return hex.EncodeToString(h[:])[:16]
}

func (e *bypassEngine) flushCookies(host string) {
	e.mu.Lock()
	delete(e.cookieCache, host)
	e.mu.Unlock()
}

func (e *bypassEngine) preflightCookies(target *url.URL) string {
	host := target.Hostname()
	e.mu.Lock()
	if c, ok := e.cookieCache[host]; ok {
		e.mu.Unlock()
		return c
	}
	e.mu.Unlock()

	client := &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	req, err := http.NewRequest(http.MethodGet, target.String(), nil)
	if err != nil {
		return ""
	}
	fp := pickFingerprint()
	req.Header.Set("User-Agent", fp.ua)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8")
	req.Header.Set("Accept-Language", "en-US,en;q=0.9")
	req.Header.Set("Sec-Fetch-Dest", "document")
	req.Header.Set("Sec-Fetch-Mode", "navigate")
	req.Header.Set("Sec-Fetch-Site", "none")
	req.Header.Set("Sec-Fetch-User", "?1")
	req.Header.Set("Upgrade-Insecure-Requests", "1")

	resp, err := client.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	var parts []string
	for _, c := range resp.Cookies() {
		parts = append(parts, c.Name+"="+c.Value)
	}
	cookieStr := strings.Join(parts, "; ")
	e.mu.Lock()
	e.cookieCache[host] = cookieStr
	e.mu.Unlock()
	return cookieStr
}

func pickFingerprint() fingerprint {
	b := make([]byte, 1)
	rand.Read(b)
	return fingerprints[int(b[0])%len(fingerprints)]
}

func (e *bypassEngine) craftBypassHeaders(targetStr string, original http.Header) http.Header {
	if strings.Contains(targetStr, "api.telegram.org") || strings.Contains(targetStr, "t.me") {
		h := http.Header{}
		ua := original.Get("User-Agent")
		if ua == "" {
			ua = "TelegramBot/1.0"
		}
		h.Set("User-Agent", ua)
		h.Set("Connection", "keep-alive")
		return h
	}

	target, err := url.Parse(targetStr)
	if err != nil {
		return http.Header{}
	}
	fp := pickFingerprint()
	cookies := e.preflightCookies(target)

	h := http.Header{}
	h.Set("User-Agent", fp.ua)
	h.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7")
	h.Set("Accept-Language", "en-US,en;q=0.9")
	h.Set("Accept-Encoding", "gzip, deflate")
	h.Set("Connection", "keep-alive")
	h.Set("Sec-Ch-Ua", fp.sec)
	h.Set("Sec-Ch-Ua-Mobile", fp.mobile)
	h.Set("Sec-Ch-Ua-Platform", fp.plat)
	h.Set("Sec-Fetch-Dest", "document")
	h.Set("Sec-Fetch-Mode", "navigate")
	h.Set("Sec-Fetch-Site", "none")
	h.Set("Sec-Fetch-User", "?1")
	h.Set("Upgrade-Insecure-Requests", "1")
	h.Set("Sec-Gpc", "1")
	h.Set("Priority", "u=0, i")
	h.Set("X-Canvas-Hash", e.canvasHash())

	if cookies != "" {
		h.Set("Cookie", cookies)
	}
	if orig := original.Get("Cookie"); orig != "" {
		if existing := h.Get("Cookie"); existing != "" {
			h.Set("Cookie", existing+"; "+orig)
		} else {
			h.Set("Cookie", orig)
		}
	}
	h.Del("Host")
	return h
}

func isChallengeResponse(status int, body []byte) bool {
	if status == http.StatusForbidden || status == http.StatusServiceUnavailable {
		return true
	}
	for _, marker := range []string{"challenge-platform", "cf-turnstile", "Just a moment"} {
		if strings.Contains(string(body), marker) {
			return true
		}
	}
	return false
}

// ============================================================
// HTTP proxy handler
// ============================================================

type httpProxy struct {
	engine *bypassEngine
}

func (p *httpProxy) client() *http.Client {
	return &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 10 {
				return http.ErrUseLastResponse
			}
			return nil
		},
	}
}

func (p *httpProxy) handle(w http.ResponseWriter, r *http.Request, targetStr string, retry int) {
	headers := p.engine.craftBypassHeaders(targetStr, r.Header)

	var body io.Reader
	if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Body != nil {
		body = r.Body
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, targetStr, body)
	if err != nil {
		http.Error(w, "Bad Target", http.StatusBadRequest)
		return
	}
	req.Header = headers

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	req = req.WithContext(ctx)

	resp, err := p.client().Do(req)
	if err != nil {
		http.Error(w, "Proxy Timeout", http.StatusGatewayTimeout)
		return
	}
	defer resp.Body.Close()

	// Challenge detection with retry (up to 2, like the original).
	if resp.StatusCode == http.StatusForbidden && retry < 2 {
		const sniffLimit = 256 * 1024
		if strings.Contains(resp.Header.Get("Content-Type"), "text/html") {
			bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, sniffLimit))
			if isChallengeResponse(resp.StatusCode, bodyBytes) {
				log.Printf("[BYPASS] Challenge detected at %s. Flushing cache & retrying...", targetStr)
				if u, perr := url.Parse(targetStr); perr == nil {
					p.engine.flushCookies(u.Hostname())
				}
				p.handle(w, r, targetStr, retry+1)
				return
			}
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusForbidden)
			w.Write(bodyBytes)
			return
		}
	}

	for k, vals := range resp.Header {
		if strings.EqualFold(k, "Content-Encoding") {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

// ============================================================
// Low-level utilities
// ============================================================

func tcpConnect(ctx context.Context, host string, port string) (net.Conn, error) {
	d := net.Dialer{}
	return d.DialContext(ctx, "tcp", net.JoinHostPort(host, port))
}

func bridge(client, upstream net.Conn) {
	defer client.Close()
	defer upstream.Close()
	done := make(chan struct{}, 2)
	go func() { io.Copy(upstream, client); done <- struct{}{} }()
	go func() { io.Copy(client, upstream); done <- struct{}{} }()
	<-done
}

// ============================================================
// CONNECT tunnel (HTTPS)
// ============================================================

func handleHTTPSTunnel(w http.ResponseWriter, r *http.Request) {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "Hijacking unsupported", http.StatusInternalServerError)
		return
	}
	clientConn, buf, err := hijacker.Hijack()
	if err != nil {
		return
	}
	defer clientConn.Close()

	host, port, _ := net.SplitHostPort(r.Host)
	if port == "" {
		port = "443"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	upstream, err := tcpConnect(ctx, host, port)
	cancel()
	if err != nil {
		fmt.Fprintf(clientConn, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
		return
	}
	defer upstream.Close()

	fmt.Fprintf(clientConn, "HTTP/1.1 200 Connection Established\r\n\r\n")
	if head := buf.Reader.Buffered(); head > 0 {
		early := make([]byte, head)
		buf.Reader.Read(early)
		upstream.Write(early)
	}
	bridge(clientConn, upstream)
}

// ============================================================
// SOCKS5 state machine
// ============================================================

func handleSocks5Conn(socket net.Conn) {
	defer func() {
		if rec := recover(); rec != nil {
			log.Printf("[SAFE] socks panic survived: %v", rec)
		}
	}()
	defer socket.Close()

	// --- VERSION handshake: expect 05 xx 00 (we accept any methods list, reply NO AUTH).
	header := make([]byte, 3)
	if _, err := io.ReadFull(socket, header); err != nil {
		return
	}
	if header[0] != 0x05 {
		return
	}
	// drain any extra advertised methods beyond what we read
	if n := int(header[1]) - 1; n > 0 {
		io.CopyN(io.Discard, socket, int64(n))
	}
	if _, err := socket.Write([]byte{0x05, 0x00}); err != nil {
		return
	}

	// --- REQUEST
	head := make([]byte, 4)
	if _, err := io.ReadFull(socket, head); err != nil {
		return
	}
	if head[0] != 0x05 || head[1] != 0x01 { // only CONNECT
		return
	}
	var host string
	var port int
	switch head[3] {
	case 0x01: // IPv4
		addr := make([]byte, 6)
		if _, err := io.ReadFull(socket, addr); err != nil {
			return
		}
		host = net.IP(addr[:4]).String()
		port = int(addr[4])<<8 | int(addr[5])
	case 0x03: // domain
		lenBuf := make([]byte, 1)
		if _, err := io.ReadFull(socket, lenBuf); err != nil {
			return
		}
		name := make([]byte, lenBuf[0])
		if _, err := io.ReadFull(socket, name); err != nil {
			return
		}
		portBuf := make([]byte, 2)
		if _, err := io.ReadFull(socket, portBuf); err != nil {
			return
		}
		host = string(name)
		port = int(portBuf[0])<<8 | int(portBuf[1])
	default:
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	upstream, err := tcpConnect(ctx, host, fmt.Sprintf("%d", port))
	cancel()
	if err != nil {
		socket.Write([]byte{0x05, 0x05, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return
	}
	defer upstream.Close()

	socket.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
	bridge(socket, upstream)
}

// ============================================================
// WebSocket tunneling
// ============================================================

// handleWebSocketTunnel implements the original's /ws://host/path feature
// (open an upstream WebSocket and pipe frames), using a minimal RFC 6455
// client + server handshake with raw frame piping — stdlib only.
func handleWebSocketTunnel(w http.ResponseWriter, r *http.Request, targetStr string) {
	if !strings.Contains(targetStr, "://") {
		http.Error(w, "Invalid Target", http.StatusBadGateway)
		return
	}
	// ws:// -> http://, wss:// -> https://
	httpURL := strings.Replace(targetStr, "ws://", "http://", 1)
	httpURL = strings.Replace(httpURL, "wss://", "https://", 1)
	target, err := url.Parse(httpURL)
	if err != nil {
		http.Error(w, "Invalid Target", http.StatusBadGateway)
		return
	}
	port := target.Port()
	if port == "" {
		if target.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}

	keyBytes := make([]byte, 16)
	rand.Read(keyBytes)
	key := base64.StdEncoding.EncodeToString(keyBytes)

	dialAddr := net.JoinHostPort(target.Hostname(), port)
	upstream, err := net.DialTimeout("tcp", dialAddr, 10*time.Second)
	if err != nil {
		http.Error(w, "Upstream WS Error", http.StatusBadGateway)
		return
	}

	path := target.RequestURI()
	reqStr := fmt.Sprintf("GET %s HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n\r\n",
		path, target.Host, key)
	if _, err := upstream.Write([]byte(reqStr)); err != nil {
		upstream.Close()
		http.Error(w, "Upstream WS Error", http.StatusBadGateway)
		return
	}

	// Read upstream 101 response headers.
	br := make([]byte, 1)
	var hdr []byte
	for len(hdr) < 8192 {
		n, err := upstream.Read(br)
		if err != nil || n == 0 {
			upstream.Close()
			http.Error(w, "Upstream WS Error", http.StatusBadGateway)
			return
		}
		hdr = append(hdr, br...)
		if len(hdr) >= 4 && strings.HasSuffix(string(hdr), "\r\n\r\n") {
			break
		}
	}
	if !strings.Contains(string(hdr), " 101 ") {
		upstream.Close()
		http.Error(w, "Upstream WS Error", http.StatusBadGateway)
		return
	}

	// Server-side handshake with the browser client.
	hj, ok := w.(http.Hijacker)
	if !ok {
		upstream.Close()
		http.Error(w, "Hijacking unsupported", http.StatusInternalServerError)
		return
	}
	clientConn, _, err := hj.Hijack()
	if err != nil {
		upstream.Close()
		return
	}
	defer clientConn.Close()
	defer upstream.Close()

	fmt.Fprintf(clientConn, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n", wsAccept(key))

	// Pipe raw frames both ways.
	bridge(clientConn, upstream)
}

func wsAccept(key string) string {
	h := sha1.New()
	// RFC 6455: SHA-1 + base64 of key + magic GUID.
	h.Write([]byte(key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"))
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}
