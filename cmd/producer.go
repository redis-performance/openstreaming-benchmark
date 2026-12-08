/*
Copyright © 2023 Redis Performance Group performance <at> redis <dot> com
*/
package cmd

import (
	"context"
	"fmt"
	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/pingcap/go-ycsb/pkg/generator"
	"github.com/redis/rueidis"
	"github.com/spf13/cobra"
	"golang.org/x/time/rate"
	"math"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"time"
)

var totalCommands uint64
var totalMessages uint64
var totalErrors uint64
var totalRedisErrors uint64
var latencies *hdrhistogram.Histogram
var latenciesTick *hdrhistogram.Histogram

const Inf = rate.Limit(math.MaxFloat64)
const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

type datapoint struct {
	success          bool
	durationMs       int64
	commandsIssued   []int
	processedEntries int
	redisError       bool
}

func stringWithCharset(length int, charset string, rng *rand.Rand) string {

	b := make([]byte, length)
	for i := range b {
		b[i] = charset[rng.Intn(len(charset))]
	}
	return string(b)
}

// producerCmd represents the producer command
var producerCmd = &cobra.Command{
	Use:   "producer",
	Short: "Producer workload doing the actual data ingestion of streams.",
	Long:  `.`,
	RunE: func(cmd *cobra.Command, args []string) (runErr error) {
		transport, err := transportFromFlags(cmd)
		if err != nil {
			return err
		}
		totalCommands, totalMessages, totalErrors, totalRedisErrors = 0, 0, 0, 0
		var testResult *TestResult
		defer finishRun(cmd, transport, &testResult, &runErr)
		host, _ := cmd.Flags().GetString("h")
		port, _ := cmd.Flags().GetInt("p")
		dataLen, _ := cmd.Flags().GetInt("d")
		rps, _ := cmd.Flags().GetInt("rps")
		rpsBurst, _ := cmd.Flags().GetInt("rps-burst")
		numberRequests, _ := cmd.Flags().GetUint64("n")
		streamMaxlen, _ := cmd.Flags().GetInt64("stream-maxlen")
		streamMaxlenExpireSeconds, _ := cmd.Flags().GetInt64("stream-maxlen-expire-secs")
		keyspaceLen, _ := cmd.Flags().GetInt64("keyspace-len")
		nClients, _ := cmd.Flags().GetUint64("c")
		auth, _ := cmd.Flags().GetString("a")
		verbose, _ := cmd.Flags().GetBool("verbose")
		seed, _ := cmd.Flags().GetInt64("random-seed")
		nameserver, _ := cmd.Flags().GetString("nameserver")
		streamPrefix, _ := cmd.Flags().GetString("stream-prefix")
		betweenClientsDelay, _ := cmd.Flags().GetDuration("between-clients-duration")
		clientKeepAlive, _ := cmd.Flags().GetDuration("client-keep-alive-time")
		loop, _ := cmd.Flags().GetBool("loop")
		readBufferEachConn, _ := cmd.Flags().GetInt("read-buffer-each-conn")
		writeBufferEachConn, _ := cmd.Flags().GetInt("write-buffer-each-conn")
		pprofPort, _ := cmd.Flags().GetInt64("pprof-port")
		waitReplicas, _ := cmd.Flags().GetInt("wait-replicas")
		waitReplicasMs, _ := cmd.Flags().GetInt("wait-replicas-timeout-ms")
		if nClients == 0 || keyspaceLen < 1 || nClients > uint64(keyspaceLen) {
			return fmt.Errorf("the number of clients needs to be smaller or equal to the number of streams")
		}
		ctx, cancel := signal.NotifyContext(cmd.Context(), os.Interrupt)
		defer cancel()

		ips, err := resolveHostnames(nameserver, host, ctx)
		if err != nil {
			return err
		}

		// a WaitGroup for the goroutines to tell us they've stopped
		wg := sync.WaitGroup{}
		var clients []rueidis.Client
		defer func() {
			cancel()
			for _, client := range clients {
				client.Close()
			}
			wg.Wait()
		}()
		testTime, _ := cmd.Flags().GetDuration("test-time")
		if testTime > 0 {
			timer := time.AfterFunc(testTime, cancel)
			defer timer.Stop()
		}

		go func() {
			http.ListenAndServe(fmt.Sprintf(":%d", pprofPort), nil)
		}()

		fmt.Printf("Using random seed: %d. Each client will have seed of %d+<client id>\n", seed, seed)

		var requestRate = Inf
		var requestBurst = rps
		useRateLimiter := false
		if rps != 0 {
			requestRate = rate.Limit(rps)
			useRateLimiter = true
			if rpsBurst != 0 {
				requestBurst = rpsBurst
			}
		}

		var rateLimiter = rate.NewLimiter(requestRate, requestBurst)

		samplesPerClient := numberRequests / nClients
		streamsPerClient := int(keyspaceLen / int64(nClients))
		fmt.Printf("samplesPerClient %d\n", samplesPerClient)
		client_update_tick := 1
		latencies = hdrhistogram.New(1, 90000000, 3)
		latenciesTick = hdrhistogram.New(1, 90000000, 3)
		value := stringWithCharset(dataLen, charset, rand.New(rand.NewSource(seed)))
		addressRand := rand.New(rand.NewSource(seed))
		datapointsChan := make(chan datapoint, numberRequests)
		startT := time.Now()
		for clientId := 0; uint64(clientId) < nClients; clientId++ {
			randSource := rand.New(rand.NewSource(seed + int64(clientId)))
			clientStreamStart := (clientId * streamsPerClient) + 1
			clientStreamEnd := (clientId + 1) * streamsPerClient
			gen := generator.NewZipfianWithRange(int64(clientStreamStart), int64(clientStreamEnd), float64(0.99))
			connectionStr := net.JoinHostPort(ips[addressRand.Int63n(int64(len(ips)))].String(), strconv.Itoa(port))
			if verbose {
				fmt.Printf("Using connection string %s for client %d\n", connectionStr, clientId)
			}

			blockingPoolSize := 1
			client, err := transport.getClientWithOptions(connectionStr, auth, blockingPoolSize, readBufferEachConn, writeBufferEachConn, clientKeepAlive)
			if err != nil {
				return fmt.Errorf("connect: %w", err)
			}
			clients = append(clients, client)

			wg.Add(1)
			go benchmarkRoutine(ctx, client, streamPrefix, value, datapointsChan, samplesPerClient, &wg, useRateLimiter, rateLimiter, gen, randSource, streamMaxlen, streamMaxlenExpireSeconds, loop, waitReplicas, waitReplicasMs)

			// delay the creation for each additional client
			time.Sleep(betweenClientsDelay)
		}

		go func() { wg.Wait(); close(datapointsChan) }()

		// listen for C-c
		c := make(chan os.Signal, 1)
		signal.Notify(c, os.Interrupt)
		defer signal.Stop(c)

		tick := time.NewTicker(time.Duration(client_update_tick) * time.Second)
		defer tick.Stop()
		_, _, duration, totalMessages, messageRateTs, percentilesTs, cmdRateTs := updateCLI(ctx, tick, c, numberRequests, loop, datapointsChan)
		messageRate := float64(totalMessages) / float64(duration.Seconds())
		avgMs := float64(latencies.Mean()) / 1000.0
		p50IngestionMs := float64(latencies.ValueAtQuantile(50.0)) / 1000.0
		p95IngestionMs := float64(latencies.ValueAtQuantile(95.0)) / 1000.0
		p99IngestionMs := float64(latencies.ValueAtQuantile(99.0)) / 1000.0
		endT := time.Now()
		fmt.Printf("\n")
		fmt.Printf("#################################################\n")
		fmt.Printf("Total Duration %.3f Seconds\n", duration.Seconds())
		fmt.Printf("Total Errors %d\n", totalErrors)
		fmt.Printf("Throughput summary: %.0f requests per second\n", messageRate)
		fmt.Printf("Latency summary (msec):\n")
		fmt.Printf("    %9s %9s %9s %9s\n", "avg", "p50", "p95", "p99")
		fmt.Printf("    %9.3f %9.3f %9.3f %9.3f\n", avgMs, p50IngestionMs, p95IngestionMs, p99IngestionMs)

		testResult = NewTestResult("", uint(nClients), uint64(rps))
		testResult.FillDurationInfo(startT, endT, duration)
		testResult.OverallClientLatencies = percentilesTs
		testResult.OverallQueryRates = messageRateTs
		testResult.CmdRateTs = cmdRateTs
		_, overallLatencies := generateLatenciesMap(latencies, duration)
		testResult.Totals = overallLatencies
		testResult.Totals["commands"] = float64(totalCommands)
		testResult.Totals["messages"] = float64(totalMessages)
		testResult.Totals["errors"] = float64(totalErrors)
		testResult.Totals["redis_errors"] = float64(totalRedisErrors)
		testResult.SetUsedRandomSeed(seed)
		return nil

	},
}

func benchmarkRoutine(ctx context.Context, client rueidis.Client, streamPrefix, value string, datapointsChan chan datapoint, samplesPerClient uint64, wg *sync.WaitGroup, useRateLimiter bool, rateLimiter *rate.Limiter, gen *generator.Zipfian, randSource *rand.Rand, streamMaxlen int64, streamMaxlenExpireSeconds int64, loop bool, waitReplicas, waitReplicasMs int) {
	streamMessages := make(map[int64]int64, 0)
	defer wg.Done()
	for i := 0; uint64(i) < samplesPerClient || loop; i++ {
		if ctx.Err() != nil {
			return
		}
		if useRateLimiter {
			if err := rateLimiter.Wait(ctx); err != nil {
				return
			}
		}
		var streamId int64
		var err error = nil
		var keyname string
		var counter int64 = streamMaxlen
		cmdsIssued := make([]int, 0, 1)
		for counter >= streamMaxlen {
			if ctx.Err() != nil {
				return
			}
			streamId = gen.Next(randSource)
			counterV, found := streamMessages[streamId]
			keyname = fmt.Sprintf("%s%d", streamPrefix, streamId)
			if found {
				counter = counterV
			} else {
				cmdsIssued = append(cmdsIssued, XLEN)
				counter, err = client.Do(ctx, client.B().Xlen().Key(keyname).Build()).AsInt64()
				if counter > 0 {
					counter++
				}
			}
			if counter >= streamMaxlen {
				if streamMaxlenExpireSeconds == 0 {
					cmdsIssued = append(cmdsIssued, DEL)
					err = client.Do(ctx, client.B().Del().Key(keyname).Build()).Error()
					counter = 0
				} else {
					var ttl int64 = -1
					cmdsIssued = append(cmdsIssued, TTL)
					cc := client.Do(ctx, client.B().Ttl().Key(keyname).Build())
					ttl, err = cc.AsInt64()
					if ttl < 0 {
						cmdsIssued = append(cmdsIssued, EXPIRE)
						//fmt.Printf("Expiring %s in %d seconds given it surpasses stream max len %d\n", keyname, streamMaxlenExpireSeconds, streamMaxlen)
						err = client.Do(ctx, client.B().Expire().Key(keyname).Seconds(streamMaxlenExpireSeconds).Build()).Error()
					}
				}
			}

		}
		counter = counter + 1
		cmdsIssued = append(cmdsIssued, XADD)
		streamEntry := fmt.Sprintf("%d", counter)
		var startT time.Time
		var endT time.Time
		if waitReplicas > 0 {
			cmds := make(rueidis.Commands, 0, 2)
			cmds = append(cmds, client.B().Xadd().Key(keyname).Id(streamEntry).FieldValue().FieldValue("field", value).Build())
			cmds = append(cmds, client.B().Wait().Numreplicas(int64(waitReplicas)).Timeout(int64(waitReplicasMs)).Build())
			startT = time.Now()
			res := client.DoMulti(ctx, cmds...)
			endT = time.Now()
			err = res[0].Error()
		} else {
			startT = time.Now()
			err = client.Do(ctx, client.B().Xadd().Key(keyname).Id(streamEntry).FieldValue().FieldValue("field", value).Build()).Error()
			endT = time.Now()
		}
		duration := endT.Sub(startT)
		streamMessages[streamId] = counter
		processed := 0
		if err == nil {
			processed = 1
		}
		select {
		case datapointsChan <- datapoint{err == nil, duration.Microseconds(), cmdsIssued, processed, isRedisError(err)}:
		case <-ctx.Done():
			return
		}
	}
}

func init() {
	rootCmd.AddCommand(producerCmd)
	producerCmd.PersistentFlags().Int("wait-replicas", 0, "If larger than 0 will wait for the specified number of replicas.")
	producerCmd.PersistentFlags().Int("wait-replicas-timeout-ms", 1000, "WAIT timeout when used together with -wait-replicas.")
}
