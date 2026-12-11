package dataplane

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sortie-ai/sortie/internal/jobtoken"
	"github.com/sortie-ai/sortie/internal/waittest"
)

var flows = []jobtoken.Flow{"stdio", "egress", "mcp", "bundles", "usage"}

type fixture struct {
	t      *testing.T
	issuer *jobtoken.Issuer
	plane  *Plane
	srv    *httptest.Server
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	issuer := jobtoken.NewIssuer()
	plane := New(issuer)
	srv := httptest.NewServer(plane.Handler())
	t.Cleanup(srv.Close)
	return &fixture{t: t, issuer: issuer, plane: plane, srv: srv}
}

// mint returns the tokens of job's attempt, one per flow.
func (f *fixture) mint(job string, attempt uint64) map[jobtoken.Flow]string {
	f.t.Helper()
	toks, err := f.issuer.Mint(job, attempt, flows)
	if err != nil {
		f.t.Fatal(err)
	}
	out := map[jobtoken.Flow]string{}
	for fl, tok := range toks {
		out[fl] = tok.Reveal()
	}
	return out
}

func (f *fixture) open(attempt int, opts Options) *Attempt {
	f.t.Helper()
	if opts.Dir == "" {
		opts.Dir = f.t.TempDir()
	}
	if opts.MaxBundleBytes == 0 {
		opts.MaxBundleBytes = 1 << 20
	}
	a, err := f.plane.Open("ONS-30", attempt, opts)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(a.Close)
	return a
}

// reply is a response with its body read.
type reply struct {
	StatusCode int
	Header     http.Header
	Body       []byte
}

func (f *fixture) do(method, path, token, contentType string, body io.Reader) reply {
	f.t.Helper()
	req, err := http.NewRequest(method, f.srv.URL+path, body)
	if err != nil {
		f.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close() //nolint:errcheck // test
	raw, _ := io.ReadAll(resp.Body)
	return reply{StatusCode: resp.StatusCode, Header: resp.Header, Body: raw}
}

const seedPath = Prefix + "bundles/jobs/ONS-30/attempts/1/seed"

// remote-runs: Seed. The seed is served to the job's live bundles token
// only; another job's token, another flow's, or none answers 401, an
// ended one 410, and none serves anything.
func TestSeedOnlyForTheJobsBundlesToken(t *testing.T) {
	f := newFixture(t)
	seed := filepath.Join(t.TempDir(), "seed.bundle")
	if err := os.WriteFile(seed, []byte("bundle bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	f.open(1, Options{Seed: seed})
	own := f.mint("ONS-30", 1)
	other := f.mint("ONS-31", 1)

	resp := f.do(http.MethodGet, seedPath, own["bundles"], "", nil)
	body := resp.Body
	if resp.StatusCode != http.StatusOK || string(body) != "bundle bytes" || resp.Header.Get("Content-Type") != "application/x-git-bundle" {
		t.Fatalf("own token: %d %q %q", resp.StatusCode, body, resp.Header.Get("Content-Type"))
	}
	for name, tok := range map[string]string{
		"another job's token": other["bundles"], "another flow's token": own["stdio"], "no token": "",
	} {
		resp := f.do(http.MethodGet, seedPath, tok, "", nil)
		body := resp.Body
		if resp.StatusCode != http.StatusUnauthorized || bytes.Contains(body, []byte("bundle bytes")) {
			t.Errorf("%s: %d %q, want 401 serving nothing", name, resp.StatusCode, body)
		}
	}
	f.issuer.OnLeaseEnd("ONS-30")
	if resp := f.do(http.MethodGet, seedPath, own["bundles"], "", nil); resp.StatusCode != http.StatusGone || bytes.Contains(resp.Body, []byte("bundle bytes")) {
		t.Errorf("ended token: %d %q, want 410 serving nothing", resp.StatusCode, resp.Body)
	}
}

// A worker that dials the stream of an attempt that ended is told the
// job is gone, not that its token is wrong, so it releases the machine;
// a token Sortie never minted still answers 401.
func TestAnEndedAttemptIsGone(t *testing.T) {
	f := newFixture(t)
	f.open(1, Options{})
	own := f.mint("ONS-30", 1)
	f.issuer.OnLeaseEnd("ONS-30")
	path := Prefix + "stdio/jobs/ONS-30/attempts/1"
	resp := f.do(http.MethodGet, path, own["stdio"], "", nil)
	var body struct {
		Error struct{ Code string } `json:"error"`
	}
	_ = json.Unmarshal(resp.Body, &body)
	if resp.StatusCode != http.StatusGone || body.Error.Code != "job_gone" {
		t.Fatalf("stdio with an ended token: %d %s, want 410 job_gone", resp.StatusCode, resp.Body)
	}
	if resp := f.do(http.MethodGet, Prefix+"stdio/jobs/ONS-30/attempts/2", own["stdio"], "", nil); resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("an ended token on another attempt: %d, want 401", resp.StatusCode)
	}
	if resp := f.do(http.MethodGet, path, own["usage"], "", nil); resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("an ended token of another flow: %d, want 401", resp.StatusCode)
	}
	if resp := f.do(http.MethodGet, path, "never-minted", "", nil); resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("a token never minted: %d, want 401", resp.StatusCode)
	}
}

func TestSeedOfAnotherAttemptRefused(t *testing.T) {
	f := newFixture(t)
	f.open(2, Options{})
	toks := f.mint("ONS-30", 2)
	if resp := f.do(http.MethodGet, seedPath, toks["bundles"], "", nil); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("attempt 2 token on attempt 1: %d, want 401", resp.StatusCode)
	}
}

// dialStdio opens the stdio stream of ONS-30 attempt 1 as a worker does.
func (f *fixture) dialStdio(token string) (net.Conn, *bufio.Reader) {
	f.t.Helper()
	return f.dialStdioAs(token, StdioProtocol)
}

// dialStdioAs opens the stream as a worker that asks for protocol.
func (f *fixture) dialStdioAs(token, protocol string) (net.Conn, *bufio.Reader) {
	f.t.Helper()
	u, _ := url.Parse(f.srv.URL)
	conn, err := net.Dial("tcp", u.Host)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { _ = conn.Close() })
	req := "GET " + Prefix + "stdio/jobs/ONS-30/attempts/1 HTTP/1.1\r\nHost: " + u.Host +
		"\r\nAuthorization: Bearer " + token + "\r\nConnection: Upgrade\r\nUpgrade: " + protocol + "\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		f.t.Fatal(err)
	}
	in := bufio.NewReader(conn)
	resp, err := http.ReadResponse(in, nil)
	if err != nil {
		f.t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols || !strings.EqualFold(resp.Header.Get("Upgrade"), protocol) {
		f.t.Fatalf("stdio upgrade: %d %q", resp.StatusCode, resp.Header.Get("Upgrade"))
	}
	return conn, in
}

type bridgeRun struct {
	stdin  *io.PipeWriter
	stdout *io.PipeReader
	stderr *bytes.Buffer
	done   chan int
}

func startBridge(a *Attempt) *bridgeRun {
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	b := &bridgeRun{stdin: inW, stdout: outR, stderr: &bytes.Buffer{}, done: make(chan int, 1)}
	go func() {
		code := RunBridge(a.Socket(), inR, outW, b.stderr)
		_ = outW.Close()
		b.done <- code
	}()
	return b
}

// remote-runs: A turn on taichi. The agent's input and output cross the
// stdio flow frame by frame, and the bridge exits with the agent's
// status.
func TestStdioCarriesTheAgentsStreams(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{})
	toks := f.mint("ONS-30", 1)
	conn, in := f.dialStdio(toks["stdio"])
	if err := a.WaitStdio(context.Background()); err != nil {
		t.Fatal(err)
	}
	b := startBridge(a)

	if _, err := b.stdin.Write([]byte("prompt\n")); err != nil {
		t.Fatal(err)
	}
	typ, payload, err := ReadFrame(in)
	if err != nil || typ != FrameStdin || string(payload) != "prompt\n" {
		t.Fatalf("worker got %q %q %v", typ, payload, err)
	}
	if err := WriteFrame(conn, FrameStdout, []byte("reply\n")); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(b.stdout).ReadString('\n')
	if err != nil || line != "reply\n" {
		t.Fatalf("bridge stdout %q %v", line, err)
	}
	_ = b.stdin.Close()
	if typ, _, err := ReadFrame(in); err != nil || typ != FrameStdinClosed {
		t.Fatalf("worker got %q %v, want stdin closed", typ, err)
	}
	if err := WriteExit(conn, 3); err != nil {
		t.Fatal(err)
	}
	if code := waittest.Receive(t, b.done, "bridge exit"); code != 3 {
		t.Fatalf("bridge exit %d, want 3", code)
	}

	if resp := f.do(http.MethodGet, Prefix+"stdio/jobs/ONS-30/attempts/1", toks["stdio"], "", nil); resp.StatusCode == http.StatusSwitchingProtocols {
		t.Fatal("a second stdio stream was accepted")
	}
}

// A stream that breaks before the agent's exit leaves the session
// silent, as a stalled agent leaves it, and reports the break.
func TestBrokenStdioLeavesTheSessionSilent(t *testing.T) {
	f := newFixture(t)
	broke := make(chan error, 1)
	a := f.open(1, Options{OnStdioBroken: func(err error) { broke <- err }})
	conn, _ := f.dialStdio(f.mint("ONS-30", 1)["stdio"])
	b := startBridge(a)
	if err := WriteFrame(conn, FrameStdout, []byte("partial")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len("partial"))
	if _, err := io.ReadFull(b.stdout, buf); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if err := waittest.Receive(t, broke, "broken stream report"); err == nil {
		t.Fatal("broken with a nil error")
	}
	select {
	case code := <-b.done:
		t.Fatalf("bridge exited %d on a broken stream, want it silent", code)
	default:
	}
	a.Close()
	if code := waittest.Receive(t, b.done, "bridge exit after close"); code == 0 {
		t.Fatal("bridge exit 0 after the attempt closed")
	}
}

func multipartBody(t *testing.T, parts map[string][]byte) (string, *bytes.Buffer) {
	t.Helper()
	body := &bytes.Buffer{}
	mw := multipart.NewWriter(body)
	for name, data := range parts {
		w, err := mw.CreateFormFile(name, name)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write(data)
	}
	_ = mw.Close()
	return mw.FormDataContentType(), body
}

const resultPath = Prefix + "bundles/jobs/ONS-30/attempts/1/result"

func TestResultCarriesTheBundleAndPRFile(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{MaxBundleBytes: 64})
	tok := f.mint("ONS-30", 1)["bundles"]

	ct, body := multipartBody(t, map[string][]byte{"bundle": bytes.Repeat([]byte("b"), 65)})
	if resp := f.do(http.MethodPost, resultPath, tok, ct, body); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized bundle: %d, want 413", resp.StatusCode)
	}
	ct, body = multipartBody(t, map[string][]byte{"bundle": []byte("the bundle"), "pr": []byte(`{"title":"t","body":"b"}`)})
	if resp := f.do(http.MethodPost, resultPath, tok, ct, body); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("result: %d, want 204", resp.StatusCode)
	}
	res, err := a.Result(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(res.Bundle); string(got) != "the bundle" || string(res.PR) != `{"title":"t","body":"b"}` {
		t.Fatalf("result %q, pr %q", got, res.PR)
	}
	ct, body = multipartBody(t, map[string][]byte{"bundle": []byte("again")})
	if resp := f.do(http.MethodPost, resultPath, tok, ct, body); resp.StatusCode != http.StatusConflict {
		t.Fatalf("second result: %d, want 409", resp.StatusCode)
	}
}

func TestResultCarriesTheHandoffFile(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{MaxBundleBytes: 64})
	tok := f.mint("ONS-30", 1)["bundles"]

	ct, body := multipartBody(t, map[string][]byte{"handoff": bytes.Repeat([]byte("h"), MaxHandoffFile+1)})
	if resp := f.do(http.MethodPost, resultPath, tok, ct, body); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized hand-off: %d, want 413", resp.StatusCode)
	}
	const handoff = `{"parts":[{"need":"n","check":"c"}]}`
	ct, body = multipartBody(t, map[string][]byte{"bundle": []byte("the bundle"), "handoff": []byte(handoff)})
	if resp := f.do(http.MethodPost, resultPath, tok, ct, body); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("result: %d, want 204", resp.StatusCode)
	}
	res, err := a.Result(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if string(res.Handoff) != handoff || res.PR != nil {
		t.Fatalf("handoff %q, pr %q", res.Handoff, res.PR)
	}
}

// The worker returns the agent's status and a review's criteria verdict
// beside the pull request suggestion; an oversized status is refused.
func TestResultCarriesTheStatusAndCriteria(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{MaxBundleBytes: 64})
	tok := f.mint("ONS-30", 1)["bundles"]

	ct, body := multipartBody(t, map[string][]byte{"status": bytes.Repeat([]byte("s"), MaxStatusFile+1)})
	if resp := f.do(http.MethodPost, resultPath, tok, ct, body); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status: %d, want 413", resp.StatusCode)
	}
	ct, body = multipartBody(t, map[string][]byte{"bundle": []byte("b"), "status": []byte("blocked\nwhy\n"), "criteria": []byte(`{"criteria":[]}`)})
	if resp := f.do(http.MethodPost, resultPath, tok, ct, body); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("result: %d, want 204", resp.StatusCode)
	}
	res, err := a.Result(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if string(res.Status) != "blocked\nwhy\n" || string(res.Criteria) != `{"criteria":[]}` || res.PR != nil {
		t.Fatalf("status %q, criteria %q, pr %q", res.Status, res.Criteria, res.PR)
	}
}

func TestResultWaitEndsWithTheAttempt(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{})
	a.Close()
	if _, err := a.Result(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("Result after close: %v, want ErrClosed", err)
	}
	if resp := f.do(http.MethodGet, seedPath, f.mint("ONS-30", 1)["bundles"], "", nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("seed of a closed attempt: %d, want 404", resp.StatusCode)
	}
}

// remote-runs: Usage. A report is passed on as it arrived, an unknown
// amount included.
func TestUsageReports(t *testing.T) {
	f := newFixture(t)
	got := make(chan Usage, 2)
	f.open(1, Options{OnUsage: func(u Usage) { got <- u }})
	toks := f.mint("ONS-30", 1)
	path := Prefix + "usage/jobs/ONS-30/attempts/1"
	if resp := f.do(http.MethodPost, path, toks["usage"], "application/json", strings.NewReader(`{"input_tokens":12000,"output_tokens":3000,"model":"m"}`)); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("usage: %d", resp.StatusCode)
	}
	if u := waittest.Receive(t, got, "usage"); u != (Usage{InputTokens: 12000, OutputTokens: 3000, Model: "m", Measured: true}) {
		t.Fatalf("usage %+v", u)
	}
	if resp := f.do(http.MethodPost, path, toks["usage"], "application/json", strings.NewReader(`{"measured":false}`)); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("unknown usage: %d", resp.StatusCode)
	}
	if u := waittest.Receive(t, got, "unknown usage"); u.Measured {
		t.Fatalf("usage %+v, want unmeasured", u)
	}
	for name, tc := range map[string]struct {
		tok, body string
		code      int
	}{
		"bundles token": {toks["bundles"], `{}`, http.StatusUnauthorized},
		"negative":      {toks["usage"], `{"input_tokens":-1}`, http.StatusBadRequest},
	} {
		if resp := f.do(http.MethodPost, path, tc.tok, "application/json", strings.NewReader(tc.body)); resp.StatusCode != tc.code {
			t.Errorf("%s: %d, want %d", name, resp.StatusCode, tc.code)
		}
	}
}

// toolServer stands in for a session's tool server behind a's tool
// socket: it answers every request with what it received.
func toolServer(t *testing.T, a *Attempt) {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", a.ToolSocket())
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { //nolint:gosec // G112: a test stand-in
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"method": r.Method, "path": r.URL.Path, "query": r.URL.RawQuery, "host": r.Host,
			"authorization": r.Header.Get("Authorization"), "body": string(body),
		})
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
}

const mcpPath = Prefix + "mcp/jobs/ONS-30/attempts/1"

// remote-runs: A tool call from taichi. A request with the attempt's
// live mcp token reaches the tool server of the attempt's own session at
// /mcp, carrying that server's bearer and not the job token; a token of
// another job, attempt or flow, or none answers 401, an ended one 410,
// and none reaches anything.
func TestMCPReachesTheAttemptsOwnToolServer(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{})
	own := f.mint("ONS-30", 1)
	other := f.mint("ONS-31", 1)

	if resp := f.do(http.MethodPost, mcpPath, own["mcp"], "application/json", strings.NewReader(`{}`)); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("before the session's tool server: %d, want 503", resp.StatusCode)
	}

	toolServer(t, a)
	a.AuthorizeTools("session-bearer")
	call := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"sortie_status"}}`
	resp := f.do(http.MethodPost, mcpPath+"?x=1", own["mcp"], "application/json", strings.NewReader(call))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("own mcp token: %d %s", resp.StatusCode, resp.Body)
	}
	var got map[string]string
	if err := json.Unmarshal(resp.Body, &got); err != nil {
		t.Fatalf("tool server answer %s: %v", resp.Body, err)
	}
	want := map[string]string{"method": http.MethodPost, "path": "/mcp", "query": "x=1", "host": "127.0.0.1",
		"authorization": "Bearer session-bearer", "body": call}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("tool server received %s = %q, want %q", k, got[k], v)
		}
	}

	refused := map[string]string{"another job's token": other["mcp"], "another flow's token": own["stdio"], "no token": ""}
	attempt2 := f.mint("ONS-30", 2)
	refused["another attempt's token"] = attempt2["mcp"]
	for name, tok := range refused {
		resp := f.do(http.MethodPost, mcpPath, tok, "application/json", strings.NewReader(call))
		if resp.StatusCode != http.StatusUnauthorized || bytes.Contains(resp.Body, []byte("session-bearer")) {
			t.Errorf("%s: %d %s, want 401 reaching nothing", name, resp.StatusCode, resp.Body)
		}
	}
	if resp := f.do(http.MethodPost, mcpPath, own["mcp"], "application/json", strings.NewReader(call)); resp.StatusCode != http.StatusGone || bytes.Contains(resp.Body, []byte("session-bearer")) {
		t.Errorf("an ended token: %d %s, want 410 reaching nothing", resp.StatusCode, resp.Body)
	}

	a.Close()
	if resp := f.do(http.MethodPost, mcpPath, f.mint("ONS-30", 1)["mcp"], "application/json", strings.NewReader(call)); resp.StatusCode != http.StatusNotFound {
		t.Errorf("closed attempt: %d, want 404", resp.StatusCode)
	}
}

// A tool server that is gone answers 502.
func TestMCPWithoutAToolServerAnswersBadGateway(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{})
	a.AuthorizeTools("session-bearer")
	if resp := f.do(http.MethodPost, mcpPath, f.mint("ONS-30", 1)["mcp"], "application/json", strings.NewReader(`{}`)); resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("no tool server: %d, want 502", resp.StatusCode)
	}
}

// A detached attempt drops the worker's stream without telling it that
// the agent's input closed, so the worker keeps its machine for the
// process that adopts the attempt; the session ending after it sends
// nothing either, and no break is reported.
func TestDetachLeavesTheWorkerWithoutStdinClosed(t *testing.T) {
	f := newFixture(t)
	broke := make(chan error, 1)
	a := f.open(1, Options{OnStdioBroken: func(err error) { broke <- err }})
	conn, in := f.dialStdio(f.mint("ONS-30", 1)["stdio"])
	b := startBridge(a)
	if _, err := b.stdin.Write([]byte("prompt\n")); err != nil {
		t.Fatal(err)
	}
	if typ, _, err := ReadFrame(in); err != nil || typ != FrameStdin {
		t.Fatalf("worker got %q %v, want the prompt", typ, err)
	}

	a.Detach()
	_ = b.stdin.Close()
	typ, _, err := ReadFrame(in)
	if err == nil {
		t.Fatalf("worker read frame %q after the detach, want the stream to end", typ)
	}
	_ = conn.Close()
	waittest.Receive(t, b.done, "bridge exit after the detach")
	select {
	case err := <-broke:
		t.Fatalf("a detached attempt reported a broken stream: %v", err)
	default:
	}
}

// While the process stops, its agent adapter closes the bridge's input
// before the attempt is detached, and the bridge sends its own
// stdin-closed frame. Keep then holds that frame back: the worker that
// got it would end the agent, report the run and delete its machine,
// and the process that adopts the attempt would find it gone.
func TestKeepHoldsBackTheBridgesStdinClosed(t *testing.T) {
	f := newFixture(t)
	var keep atomic.Bool
	a := f.open(1, Options{Keep: keep.Load})
	conn, in := f.dialStdio(f.mint("ONS-30", 1)["stdio"])
	b := startBridge(a)
	if _, err := b.stdin.Write([]byte("prompt\n")); err != nil {
		t.Fatal(err)
	}
	if typ, _, err := ReadFrame(in); err != nil || typ != FrameStdin {
		t.Fatalf("worker got %q %v, want the prompt", typ, err)
	}

	keep.Store(true)
	_ = b.stdin.Close()
	frames := make(chan byte, 4)
	go func() {
		for {
			typ, _, err := ReadFrame(in)
			if err != nil {
				close(frames)
				return
			}
			frames <- typ
		}
	}()
	a.Detach()
	for typ := range frames {
		if typ == FrameStdinClosed {
			t.Fatal("the worker was told the agent's input closed while the attempt is kept")
		}
	}
	_ = conn.Close()
	waittest.Receive(t, b.done, "bridge exit after the detach")
}

// A worker that speaks sortie-stdio/2 returns the agent's .sortie files
// whenever Sortie asks between turns: the request reaches it as an S
// frame, its F answer reaches Sortie and never the session.
func TestSortieFilesBetweenTurns(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{})
	conn, in := f.dialStdioAs(f.mint("ONS-30", 1)["stdio"], StdioProtocolFiles)
	b := startBridge(a)
	if err := a.WaitStdio(context.Background()); err != nil {
		t.Fatal(err)
	}

	type answer struct {
		files map[string][]byte
		err   error
	}
	got := make(chan answer, 1)
	go func() {
		files, err := a.SortieFiles(context.Background())
		got <- answer{files, err}
	}()
	typ, payload, err := ReadFrame(in)
	if err != nil || typ != FrameSortieFilesRequest || len(payload) != 0 {
		t.Fatalf("worker got %q %q %v, want the files request", typ, payload, err)
	}
	if err := WriteFrame(conn, FrameSortieFiles, []byte(`{"criteria.json":"eyJjcml0ZXJpYSI6W119","status":null}`)); err != nil {
		t.Fatal(err)
	}
	ans := waittest.Receive(t, got, "the agent's .sortie files")
	if ans.err != nil || string(ans.files["criteria.json"]) != `{"criteria":[]}` || len(ans.files) != 1 {
		t.Fatalf("files %q %v, want the criteria verdict alone", ans.files, ans.err)
	}

	// The stream goes on: the agent's output still reaches the session,
	// and nothing of the files answer did.
	if err := WriteFrame(conn, FrameStdout, []byte("reply\n")); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(b.stdout).ReadString('\n')
	if err != nil || line != "reply\n" {
		t.Fatalf("bridge stdout %q %v", line, err)
	}
}

// A worker on sortie-stdio/1 is never sent a frame it does not know:
// asking it for the files answers ErrNoSortieFiles at once.
func TestSortieFilesNotAskedOfAnOlderWorker(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{})
	_, _ = f.dialStdio(f.mint("ONS-30", 1)["stdio"])
	if err := a.WaitStdio(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SortieFiles(context.Background()); !errors.Is(err, ErrNoSortieFiles) {
		t.Fatalf("err = %v, want ErrNoSortieFiles", err)
	}
}

// A worker that does not answer leaves the request to its context.
func TestSortieFilesWaitEndsWithTheContext(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{})
	_, _ = f.dialStdioAs(f.mint("ONS-30", 1)["stdio"], StdioProtocolFiles)
	if err := a.WaitStdio(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := a.SortieFiles(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the deadline", err)
	}
}

// A worker that speaks sortie-stdio/3 answers both workspace probe (W/P)
// and .sortie files (S/F) requests between turns without leaking either
// frame to the agent session stream.
func TestWorkspaceProbeBetweenTurns(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{})
	conn, in := f.dialStdioAs(f.mint("ONS-30", 1)["stdio"], StdioProtocolProbe)
	b := startBridge(a)
	if err := a.WaitStdio(context.Background()); err != nil {
		t.Fatal(err)
	}

	type probeAns struct {
		probe WorkspaceProbe
		err   error
	}
	gotProbe := make(chan probeAns, 1)
	go func() {
		p, err := a.WorkspaceProbe(context.Background())
		gotProbe <- probeAns{p, err}
	}()

	typ, payload, err := ReadFrame(in)
	if err != nil || typ != FrameWorkspaceProbeRequest || len(payload) != 0 {
		t.Fatalf("worker got %q %q %v, want FrameWorkspaceProbeRequest", typ, payload, err)
	}

	// Send > maxProbePaths dirty entries to verify bounding preserves total count.
	manyDirty := make([]string, maxProbePaths+5)
	for i := range manyDirty {
		manyDirty[i] = "file-" + string(rune('a'+i%26)) + ".go"
	}
	wirePayload, err := json.Marshal(WorkspaceProbe{
		HeadSHA:        "deadbeef",
		CommitsAhead:   2,
		CommitSubjects: []string{"feat: one", "feat: two"},
		DirtyFiles:     manyDirty,
		DirtyCount:     len(manyDirty),
		UntrackedFiles: []string{"new.go"},
		UntrackedCount: 1,
		WorktreeDigest: "digest-1",
		HasPRJSON:      false,
		HasStatus:      false,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(conn, FrameWorkspaceProbe, wirePayload); err != nil {
		t.Fatal(err)
	}

	ans := waittest.Receive(t, gotProbe, "workspace probe response")
	if ans.err != nil {
		t.Fatalf("WorkspaceProbe error = %v", ans.err)
	}
	if ans.probe.HeadSHA != "deadbeef" || ans.probe.CommitsAhead != 2 || len(ans.probe.CommitSubjects) != 2 {
		t.Fatalf("probe = %+v, want head deadbeef and 2 commits", ans.probe)
	}
	if ans.probe.DirtyCount != maxProbePaths+5 || len(ans.probe.DirtyFiles) != maxProbePaths {
		t.Fatalf("dirty count=%d len=%d, want count=%d bounded len=%d", ans.probe.DirtyCount, len(ans.probe.DirtyFiles), maxProbePaths+5, maxProbePaths)
	}
	if ans.probe.UntrackedCount != 1 || len(ans.probe.UntrackedFiles) != 1 || ans.probe.UntrackedFiles[0] != "new.go" {
		t.Fatalf("untracked = %+v, want [new.go]", ans.probe.UntrackedFiles)
	}

	// sortie-stdio/3 workers also retain sortie-stdio/2 S/F capability.
	type filesAns struct {
		files map[string][]byte
		err   error
	}
	gotFiles := make(chan filesAns, 1)
	go func() {
		files, err := a.SortieFiles(context.Background())
		gotFiles <- filesAns{files, err}
	}()
	typ, payload, err = ReadFrame(in)
	if err != nil || typ != FrameSortieFilesRequest || len(payload) != 0 {
		t.Fatalf("worker got %q %q %v, want FrameSortieFilesRequest", typ, payload, err)
	}
	if err := WriteFrame(conn, FrameSortieFiles, []byte(`{"status":"YmxvY2tlZAo="}`)); err != nil {
		t.Fatal(err)
	}
	fAns := waittest.Receive(t, gotFiles, "sortie files on stdio/3")
	if fAns.err != nil || string(fAns.files["status"]) != "blocked\n" {
		t.Fatalf("files = %q %v, want status=blocked", fAns.files, fAns.err)
	}

	// Agent stdout remains untouched by W/P and S/F frames.
	if err := WriteFrame(conn, FrameStdout, []byte("ok\n")); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(b.stdout).ReadString('\n')
	if err != nil || line != "ok\n" {
		t.Fatalf("bridge stdout %q %v", line, err)
	}
}

// Workers on sortie-stdio/2 and sortie-stdio/1 are never sent W frames:
// WorkspaceProbe returns ErrNoWorkspaceProbe immediately.
func TestWorkspaceProbeFallbackOnOlderWorkers(t *testing.T) {
	for _, proto := range []string{StdioProtocol, StdioProtocolFiles} {
		t.Run(proto, func(t *testing.T) {
			f := newFixture(t)
			a := f.open(1, Options{})
			_, _ = f.dialStdioAs(f.mint("ONS-30", 1)["stdio"], proto)
			if err := a.WaitStdio(context.Background()); err != nil {
				t.Fatal(err)
			}
			if _, err := a.WorkspaceProbe(context.Background()); !errors.Is(err, ErrNoWorkspaceProbe) {
				t.Fatalf("WorkspaceProbe(%s) err = %v, want ErrNoWorkspaceProbe", proto, err)
			}
		})
	}
}

// A sortie-stdio/3 worker that does not answer a workspace probe respects
// the caller's context deadline.
func TestWorkspaceProbeWaitEndsWithContext(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{})
	_, _ = f.dialStdioAs(f.mint("ONS-30", 1)["stdio"], StdioProtocolProbe)
	if err := a.WaitStdio(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := a.WorkspaceProbe(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
}

// receiveResult accepts the optional bounded wip_patch multipart part and
// refuses one exceeding MaxWIPPatchFile.
func TestResultCarriesWIPPatch(t *testing.T) {
	f := newFixture(t)
	a := f.open(1, Options{MaxBundleBytes: 64})
	tok := f.mint("ONS-30", 1)["bundles"]

	ct, body := multipartBody(t, map[string][]byte{"wip_patch": bytes.Repeat([]byte("p"), MaxWIPPatchFile+1)})
	if resp := f.do(http.MethodPost, resultPath, tok, ct, body); resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized wip_patch: %d, want 413", resp.StatusCode)
	}

	const patch = "diff --git a/foo.go b/foo.go\n+func wip() {}\n"
	ct, body = multipartBody(t, map[string][]byte{"bundle": []byte("b"), "wip_patch": []byte(patch)})
	if resp := f.do(http.MethodPost, resultPath, tok, ct, body); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("result with wip_patch: %d %s, want 204", resp.StatusCode, resp.Body)
	}
	res, err := a.Result(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if string(res.WIPPatch) != patch {
		t.Fatalf("res.WIPPatch = %q, want %q", res.WIPPatch, patch)
	}
}
