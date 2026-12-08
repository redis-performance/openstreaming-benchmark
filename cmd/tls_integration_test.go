package cmd

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	mathrand "math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/go-ycsb/pkg/generator"
	"github.com/redis-performance/openstreaming-benchmark/internal/tlsbench"
	"github.com/redis/rueidis"
)

type redisFixture struct {
	address, plainAddress, ca, cert, key string
	admin                                rueidis.Client
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

func testCertificates(t *testing.T, dir string) (string, string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "per-run test CA"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: []string{"localhost"}, NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca, &leafKey.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	write := func(name, kind string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	return write("ca.pem", "CERTIFICATE", caDER), write("cert.pem", "CERTIFICATE", der), write("key.pem", "PRIVATE KEY", keyDER)
}

func startRedis(t *testing.T, group string, mutual bool) *redisFixture {
	t.Helper()
	binary := os.Getenv("REDIS_SERVER")
	if binary == "" {
		var err error
		binary, err = exec.LookPath("redis-server")
		if err != nil {
			if os.Getenv("TLSBENCH_REQUIRE_GROUPS") == "1" {
				t.Fatal("required integration tests need redis-server on PATH or REDIS_SERVER")
			}
			t.Skip("integration tests require redis-server on PATH or REDIS_SERVER")
		}
	}
	dir := t.TempDir()
	ca, cert, key := testCertificates(t, dir)
	port, tlsPort := freePort(t), freePort(t)
	for tlsPort == port {
		tlsPort = freePort(t)
	}
	auth := "no"
	if mutual {
		auth = "yes"
	}
	config := fmt.Sprintf("bind 127.0.0.1 -::1\nprotected-mode no\nport %d\ntls-port %d\ntls-cert-file %s\ntls-key-file %s\ntls-ca-cert-file %s\ntls-auth-clients %s\ntls-protocols TLSv1.3\ntls-ciphersuites TLS_AES_128_GCM_SHA256\nsave \"\"\nappendonly no\ndir %s\n", port, tlsPort, cert, key, ca, auth, dir)
	if group != "" {
		config += "tls-groups " + group + "\n"
	}
	configFile := filepath.Join(dir, "redis.conf")
	if err := os.WriteFile(configFile, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(dir, "redis.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(binary, configFile)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		log.Close()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill(); <-done; log.Close() })
	f := &redisFixture{address: net.JoinHostPort("127.0.0.1", strconv.Itoa(tlsPort)), plainAddress: net.JoinHostPort("127.0.0.1", strconv.Itoa(port)), ca: ca, cert: cert, key: key}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", f.plainAddress, 50*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		select {
		case err := <-done:
			done <- err
			data, _ := os.ReadFile(logPath)
			if group != "" && os.Getenv("TLSBENCH_REQUIRE_GROUPS") != "1" && (strings.Contains(string(data), "Bad directive") || strings.Contains(string(data), "Failed to set supported groups")) {
				t.Skipf("Redis does not support requested tls-groups (set TLSBENCH_REQUIRE_GROUPS=1 to require it): %s", data)
			}
			t.Fatalf("Redis exited: %v\n%s", err, data)
		default:
		}
		time.Sleep(20 * time.Millisecond)
	}
	f.admin, err = (*clientTransport)(nil).getClientWithOptions(f.plainAddress, "", 1, DefaultReadBuffer, DefaultWriteBuffer, time.Second)
	if err != nil {
		data, _ := os.ReadFile(logPath)
		t.Fatalf("Redis startup: %v\n%s", err, data)
	}
	t.Cleanup(f.admin.Close)
	info, _ := f.admin.Do(context.Background(), f.admin.B().Info().Section("server").Build()).ToString()
	t.Log(info)
	return f
}

func (f *redisFixture) transport(t *testing.T, group string, mutual bool) *clientTransport {
	t.Helper()
	cert, key := "", ""
	if mutual {
		cert, key = f.cert, f.key
	}
	cfg, err := tlsbench.LoadClientConfig(f.ca, cert, key)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ServerName = "localhost"
	recorder, err := (tlsbench.Options{Groups: group, Version: "TLSv1.3", ExpectedSuite: "TLS_AES_128_GCM_SHA256", Percentiles: "50,99,99.9,100"}).Configure(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return &clientTransport{config: cfg, recorder: recorder}
}

func newFixtureClient(t *testing.T, f *redisFixture, transport *clientTransport) rueidis.Client {
	t.Helper()
	client, err := transport.getClientWithOptions(f.address, "", 2, DefaultReadBuffer, DefaultWriteBuffer, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func TestTLSStreamsReconnect(t *testing.T) {
	// Isolate replacement from random selection among stale multiplexed connections.
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	for _, group := range []string{"X25519", "X25519MLKEM768"} {
		t.Run(group, func(t *testing.T) {
			f := startRedis(t, group, true)
			transport := f.transport(t, group, true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			timer := time.AfterFunc(10*time.Second, cancel)
			defer timer.Stop()
			setup := newFixtureClient(t, f, transport)
			if err := setup.Do(ctx, setup.B().XgroupCreate().Key("stream1").Group("group").Id("0").Mkstream().Build()).Error(); err != nil {
				t.Fatal(err)
			}
			if err := setup.Do(ctx, setup.B().XgroupCreateconsumer().Key("stream1").Group("group").Consumer("consumer").Build()).Error(); err != nil {
				t.Fatal(err)
			}
			setup.Close()
			producer, consumer := newFixtureClient(t, f, transport), newFixtureClient(t, f, transport)
			beforePool := transport.recorder.Snapshot().Full
			for _, block := range []int64{-1, 1} {
				read := getXreadGroupCmd(consumer, "group", "consumer", 1, block, "stream1")
				if read.IsBlock() != (block >= 0) {
					t.Fatalf("blocking pool routing for BLOCK %d", block)
				}
				if err := consumer.Do(ctx, read).Error(); err != rueidis.Nil {
					t.Fatalf("empty stream: %v", err)
				}
			}
			if transport.recorder.Snapshot().Full <= beforePool {
				t.Fatal("blocking pool handshake not measured")
			}
			consumerPoints := make(chan datapoint, 100)
			var consumers sync.WaitGroup
			consumers.Add(1)
			go benchmarkConsumerRoutine(ctx, consumer, consumerPoints, &consumers, "stream1", "group", "consumer", 100, 1, false, nil)
			defer func() { cancel(); consumer.Close(); consumers.Wait() }()
			produce := func(waitReplicas int) {
				var wg sync.WaitGroup
				wg.Add(1)
				points := make(chan datapoint, 1)
				benchmarkRoutine(ctx, producer, "stream", "payload", points, 1, &wg, false, nil, generator.NewZipfianWithRange(1, 1, 0.99), mathrand.New(mathrand.NewSource(1)), 100, 0, false, waitReplicas, 1)
				select {
				case p := <-points:
					if !p.success || p.processedEntries != 1 || p.commandsIssued[len(p.commandsIssued)-1] != XADD {
						t.Fatalf("XADD accounting: %+v", p)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				for {
					select {
					case p := <-consumerPoints:
						if p.processedEntries == 0 {
							if !p.success {
								t.Logf("consumer failed operation: %+v", p)
							}
							continue
						}
						if !p.success || p.processedEntries != 1 || p.commandsIssued[len(p.commandsIssued)-1] != XACK {
							t.Fatalf("XACK accounting: %+v", p)
						}
						return
					case <-ctx.Done():
						pending, pendingErr := f.admin.Do(context.Background(), f.admin.B().Xpending().Key("stream1").Group("group").Build()).ToAny()
						t.Fatalf("consumer timeout (WAIT=%d), pending=%v error=%v", waitReplicas, pending, pendingErr)
					}
				}
			}
			produce(0)
			before := transport.recorder.Snapshot()
			killed, err := f.admin.Do(ctx, f.admin.B().ClientKill().TypeNormal().SkipmeYes().Build()).AsInt64()
			if err != nil || killed < 2 {
				t.Fatalf("kill physical connections: %d, %v", killed, err)
			}
			// Reconnect with read-only operations before issuing a non-idempotent XADD.
			for _, client := range []rueidis.Client{producer, consumer} {
				for client.Do(ctx, client.B().Xlen().Key("stream1").Build()).Error() != nil {
					if ctx.Err() != nil {
						t.Fatal(ctx.Err())
					}
					time.Sleep(time.Millisecond)
				}
			}
			for {
				info, err := f.admin.Do(ctx, f.admin.B().Info().Section("clients").Build()).ToString()
				if err == nil && strings.Contains(info, "blocked_clients:1\r\n") {
					break
				}
				if ctx.Err() != nil {
					t.Fatalf("replacement blocking reader not ready: %v", ctx.Err())
				}
				time.Sleep(time.Millisecond)
			}
			produce(1)
			after := transport.recorder.Snapshot()
			if after.Full <= before.Full {
				t.Fatalf("replacement handshakes not measured: before=%+v after=%+v", before, after)
			}
			if after.First == nil || after.First.Group != group || after.First.Protocol != "TLS 1.3" || after.First.Suite != "TLS_AES_128_GCM_SHA256" {
				t.Fatalf("negotiated: %+v", after.First)
			}
			if after.Resumed != 0 || after.SuiteMismatches != 0 {
				t.Fatalf("unexpected TLS outcomes: %+v", after)
			}
			if after.Percentiles["p99.9"] != nil || after.Max == nil {
				t.Fatalf("sample-aware tails: %+v", after.Row)
			}
			pending, err := f.admin.Do(ctx, f.admin.B().Xpending().Key("stream1").Group("group").Build()).ToArray()
			if err != nil {
				t.Fatal(err)
			}
			n, err := pending[0].AsInt64()
			if err != nil || n != 0 {
				t.Fatalf("pending after XACK: %d, %v", n, err)
			}
			length, err := f.admin.Do(ctx, f.admin.B().Xlen().Key("stream1").Build()).AsInt64()
			if err != nil || length != 2 {
				t.Fatalf("stream length: %d, %v", length, err)
			}
		})
	}
}

func TestTLSVerification(t *testing.T) {
	f := startRedis(t, "X25519", true)
	for _, name := range []string{"ordinary TLS", "wrong hostname", "untrusted CA", "missing client certificate", "incompatible group", "wrong suite"} {
		t.Run(name, func(t *testing.T) {
			transport := f.transport(t, "", name != "missing client certificate")
			switch name {
			case "wrong hostname":
				transport.config.ServerName = "wrong.invalid"
			case "untrusted CA":
				transport.config.RootCAs = x509.NewCertPool()
			case "incompatible group":
				var err error
				transport.recorder, err = (tlsbench.Options{Groups: "X25519MLKEM768"}).Configure(transport.config)
				if err != nil {
					t.Fatal(err)
				}
			case "wrong suite":
				var err error
				transport.recorder, err = (tlsbench.Options{ExpectedSuite: "TLS_AES_256_GCM_SHA384"}).Configure(transport.config)
				if err != nil {
					t.Fatal(err)
				}
			}
			client, err := transport.getClientWithOptions(f.address, "", 1, DefaultReadBuffer, DefaultWriteBuffer, time.Second)
			if client != nil {
				client.Close()
			}
			if name == "ordinary TLS" {
				if err != nil || transport.recorder.Snapshot().Full == 0 {
					t.Fatalf("ordinary TLS: %v", err)
				}
			} else if err == nil {
				t.Fatal("invalid TLS settings connected successfully")
			}
			if name == "wrong suite" && transport.recorder.Snapshot().SuiteMismatches == 0 {
				t.Fatal("suite mismatch not recorded")
			}
		})
	}
}

func TestCLIProcess(t *testing.T) {
	if os.Getenv("OSB_CLI_TEST") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			rootCmd.SetArgs(os.Args[i+1:])
			Execute()
			os.Exit(0)
		}
	}
	os.Exit(2)
}

func runCLI(t *testing.T, args ...string) ([]byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestCLIProcess$", "--"}, args...)...)
	cmd.Env = append(os.Environ(), "OSB_CLI_TEST=1")
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("CLI timed out: %s", output)
	}
	return output, err
}

func TestCLIFlags(t *testing.T) {
	for _, args := range [][]string{
		{"--tls-groups", "X25519"},
		{"--tls", "--tls-groups", "invalid"},
		{"--tls", "--tls-groups", "X25519,X25519"},
		{"--tls", "--tls-version", "TLSv1.9"},
		{"--tls", "--tls-version", "TLSv1.2", "--tls-groups", "X25519"},
		{"--tls", "--tls-ciphersuites", "invalid"},
		{"--tls", "--tls-percentiles", "NaN"},
		{"--tls", "--tls-percentiles", "101"},
		{"--tls", "--tls-cert", "missing"},
	} {
		output, err := runCLI(t, append([]string{"producer"}, args...)...)
		if err == nil || !strings.Contains(string(output), "Error:") {
			t.Fatalf("args %v: %v\n%s", args, err, output)
		}
	}
}

func TestCLIReports(t *testing.T) {
	f := startRedis(t, "", false)
	_, tlsPort, _ := net.SplitHostPort(f.address)
	_, plainPort, _ := net.SplitHostPort(f.plainAddress)
	for _, mode := range []string{"TLS producer", "TLS hostname", "TLS consumer", "plaintext", "plaintext consumer", "Redis auth error", "consumer setup error", "TLS verification error", "TCP error", "JSON output error"} {
		t.Run(mode, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "result.json")
			if mode == "JSON output error" {
				file = t.TempDir()
			}
			args := []string{"producer", "--h", "127.0.0.1", "--p", tlsPort, "--c", "1", "--keyspace-len", "1", "--n", "2", "--pprof-port", "0", "--stream-prefix", strings.ReplaceAll(mode, " ", ""), "--json-out-file", file}
			if strings.HasPrefix(mode, "plaintext") {
				args[4] = plainPort
			} else {
				args = append(args, "--tls", "--tls-cacert", f.ca, "--tls-server-name", "localhost", "--tls-version", "TLSv1.3")
			}
			switch mode {
			case "TLS hostname":
				args[2] = "localhost"
				args = append(args, "--tls-server-name", "")
			case "TLS consumer", "plaintext consumer":
				args[0] = "consumer"
				args = append(args, "--consumers-per-stream-min", "1", "--consumers-per-stream-max", "1", "--stream-read-block-ms", "0", "--test-time", "200ms")
			case "consumer setup error":
				args[0] = "consumer"
				args = append(args, "--consumers-per-stream-min", "1", "--consumers-per-stream-max", "1")
				if err := f.admin.Do(context.Background(), f.admin.B().Set().Key("consumersetuperror1").Value("wrong type").Build()).Error(); err != nil {
					t.Fatal(err)
				}
			case "Redis auth error":
				args = append(args, "--a", "wrong")
			case "TLS verification error":
				args = append(args, "--tls-server-name", "wrong.invalid")
			case "TCP error":
				args = append(args, "--p", strconv.Itoa(freePort(t)))
			}
			output, err := runCLI(t, args...)
			failure := strings.Contains(mode, "error")
			if (err != nil) != failure {
				t.Fatalf("exit: %v\n%s", err, output)
			}
			if mode == "JSON output error" {
				if !strings.Contains(string(output), "TLS handshakes:") || !strings.Contains(string(output), "save results:") {
					t.Fatalf("missing partial output: %s", output)
				}
				return
			}
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatalf("report: %v\n%s", err, output)
			}
			var result struct {
				TLS   *tlsbench.Report
				Error string
			}
			if err := json.Unmarshal(data, &result); err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(mode, "plaintext") {
				if result.TLS != nil || strings.Contains(string(output), "TLS handshakes:") {
					t.Fatalf("plaintext got TLS report: %s", output)
				}
				return
			}
			if result.TLS == nil || !strings.Contains(string(output), "TLS handshakes:") {
				t.Fatalf("missing TLS report: %s", output)
			}
			if failure && result.Error == "" {
				t.Fatal("partial report missing terminal error")
			}
			if failure && strings.Index(string(output), "TLS handshakes:") > strings.Index(string(output), "Error:") {
				t.Fatal("TLS report must precede terminal error")
			}
			if mode == "TCP error" && result.TLS.TCPFailures == 0 {
				t.Fatal("missing TCP error")
			}
			if mode == "TLS verification error" && result.TLS.Failed == 0 {
				t.Fatal("missing handshake error")
			}
			if mode == "Redis auth error" && result.TLS.Full == 0 {
				t.Fatal("missing successful TLS handshake before auth error")
			}
			if mode == "TLS consumer" && result.TLS.Full < 3 {
				t.Fatalf("setup, data and blocking pool not all measured: %+v", result.TLS)
			}
		})
	}
}
