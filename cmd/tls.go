package cmd

import (
	"fmt"
	"os"
	"runtime"
	"runtime/debug"

	"github.com/redis-performance/openstreaming-benchmark/internal/tlsbench"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

func transportFromFlags(cmd *cobra.Command) (*clientTransport, error) {
	flags := cmd.Flags()
	enabled, _ := flags.GetBool("tls")
	if !enabled {
		for _, name := range []string{"tls-cacert", "tls-cert", "tls-key", "tls-server-name", "tls-groups", "tls-version", "tls-ciphersuites", "tls-percentiles"} {
			if flags.Changed(name) {
				return nil, fmt.Errorf("--%s requires --tls", name)
			}
		}
		return nil, nil
	}
	get := func(name string) string { value, _ := flags.GetString(name); return value }
	config, err := tlsbench.LoadClientConfig(get("tls-cacert"), get("tls-cert"), get("tls-key"))
	if err != nil {
		return nil, err
	}
	config.ServerName = get("tls-server-name")
	if config.ServerName == "" {
		config.ServerName = get("h")
	}
	options := tlsbench.Options{
		Groups: get("tls-groups"), Version: get("tls-version"),
		ExpectedSuite: get("tls-ciphersuites"), Percentiles: get("tls-percentiles"),
	}
	recorder, err := options.Configure(config)
	if err != nil {
		return nil, err
	}
	return &clientTransport{config: config, recorder: recorder}, nil
}

func runMetadata(cmd *cobra.Command) map[string]interface{} {
	workload := map[string]string{}
	cmd.Flags().VisitAll(func(flag *pflag.Flag) {
		switch flag.Name {
		case "a", "tls-key", "tls-cert", "tls-cacert":
			return
		}
		workload[flag.Name] = flag.Value.String()
	})
	metadata := map[string]interface{}{
		"toolchain": runtime.Version(), "os": runtime.GOOS, "architecture": runtime.GOARCH,
		"client_crypto": "Go crypto/tls", "session_policy": "client session cache disabled; full handshakes",
		"workload": cmd.Name(), "parameters": workload, "git_sha": toolGitSHA1(),
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/redis/rueidis" {
				metadata["rueidis_version"] = dep.Version
			}
		}
	}
	return metadata
}

func finishRun(cmd *cobra.Command, transport *clientTransport, result **TestResult, runErr *error) {
	if *result == nil {
		*result = NewTestResult("", 0, 0)
	}
	if transport != nil {
		transport.recorder.Print(cmd.ErrOrStderr())
		(*result).TLS = transport.recorder.Snapshot()
		(*result).Environment = runMetadata(cmd)
		(*result).Environment["server_info"] = transport.server
	}
	if *runErr != nil {
		(*result).Error = (*runErr).Error()
	}
	file, _ := cmd.Flags().GetString("json-out-file")
	if err := saveJsonResult(*result, file); err != nil {
		if *runErr == nil {
			*runErr = err
		} else {
			fmt.Fprintln(os.Stderr, err)
		}
	}
}
