// SSE load client: N concurrent long-lived streams, delivery latency measured
// per event. Optional oneshots on the SAME connection(s).
//
// Why not h2load: it measures request throughput. A long-lived stream has one
// request and then behaves for minutes, so req/s says nothing about it. What
// matters is whether event k reaches the client on time while many other
// streams are open, and whether one stalled consumer delays everybody else.
// A mixed run asks the other question a oneshot bench cannot: does a live
// SSE handler stop ingest of new requests on that socket?
//
// The client is Go because its HTTP/2 stack shares no code with either server
// under test. Streams multiplex over ONE connection per server by default,
// which is the shape being measured: h2 stream concurrency, not socket count.
// Oneshot workers reuse those Transports, so they cannot accidentally become
// a second TCP connection.
//
// Reported per arm:
//   - streams opened, and how many delivered at least one event
//   - events delivered against events expected from the interval
//   - delivery latency p50/p99/max, where latency is (client receive time -
//     the server timestamp inside the event)
//   - with -stall, one stream stops reading; the p99 of the OTHERS is the
//     number that matters, because that is head-of-line blocking made visible
//   - with -oneshot-url, completed oneshots, rps, and oneshot p50/p99/max
//   - streams whose body ended before the window closed (ended_early) and
//     read errors (scan_err). A stream that opened, delivered, and then died
//     counts in neither `failed` nor a low `delivering`, so without these a
//     truncated run reads as clean.
//   - `sse fair`: events per measured stream (min, median, max, and the count
//     the interval promises when -interval-ms is set) and the longest gap
//     between two events of one stream. Pooled percentiles are dominated by
//     the fast streams; these show the slowest one.
//   - `sse conns`: the same per TCP connection, keyed by the client port the
//     Go transport really dialed (httptrace GotConn), because Go can open a
//     second socket per Transport when the server's stream limit is hit.
//   - `client CPU`: this process's own user + system time over the whole run
//     (getrusage), opening and warmup included, like the harness's server
//     CPU. A server that sends many small TCP segments and TLS records makes
//     the client read, decrypt and wake for each one, so this cost lands on
//     the peer and the server's own CPU line does not show it.
//
// Mixed shapes (placement work, t-2502): -light-conns adds Transports that
// carry -light-streams streams each; -churn-workers loops short connections
// (a fresh Transport, -churn-reqs requests, closed) for the whole run, so the
// server's accept order interleaves them with the long-lived ones;
// -stagger-ms spaces out the long-lived connections' opens.
package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type result struct {
	stream     int
	transport  int
	light      bool
	port       int
	events     int
	latencies  []time.Duration
	err        error
	stalled    bool
	endedEarly bool
	scanErr    error
	maxGap     time.Duration
	lastRecv   int64
}

func main() {
	url := flag.String("url", "", "SSE endpoint")
	oneshotURL := flag.String("oneshot-url", "", "oneshot GET on the same connection(s); empty skips oneshots")
	oneshotWorkers := flag.Int("oneshot-workers", 8, "concurrent oneshot workers sharing the SSE Transports")
	streams := flag.Int("streams", 100, "concurrent SSE streams; 0 is oneshot-only")
	seconds := flag.Int("seconds", 10, "measurement window")
	warmup := flag.Int("warmup", 1, "discarded seconds after every stream opens")
	stall := flag.Bool("stall", false, "one stream stops reading after opening")
	conns := flag.Int("conns", 1, "TCP connections to spread the streams over")
	label := flag.String("label", "arm", "name for the report")
	lightConns := flag.Int("light-conns", 0, "extra connections carrying -light-streams streams each")
	lightStreams := flag.Int("light-streams", 10, "streams per light connection")
	churnWorkers := flag.Int("churn-workers", 0, "workers looping short connections for the whole run")
	churnReqs := flag.Int("churn-reqs", 5, "requests per short connection")
	churnURL := flag.String("churn-url", "", "URL the short connections GET (required with -churn-workers)")
	churnPauseMs := flag.Int("churn-pause-ms", 0, "pause after each short connection; paces the churn so closed sockets in TIME_WAIT cannot exhaust the client's ephemeral ports (about 16k on macOS)")
	staggerMs := flag.Int("stagger-ms", 0, "delay between opening successive long-lived connections")
	intervalMs := flag.Int("interval-ms", 0, "server SSE interval, for the expected events per stream (0: not reported)")
	// For a harness whose run length is not known when it starts the client
	// (tools/rss-stability.sh): -seconds is then only an upper bound. The
	// report still prints, but every rate and expected count in it assumes
	// the full -seconds, so read only the counts.
	interruptEnds := flag.Bool("interrupt-ends-window", false, "SIGINT closes the measurement window early and still prints the report")
	flag.Parse()
	if *seconds <= 0 || *warmup < 0 || *conns <= 0 || *oneshotWorkers <= 0 {
		fmt.Fprintln(os.Stderr, "-seconds and -conns and -oneshot-workers must be positive; -warmup must be non-negative")
		os.Exit(1)
	}
	if *streams < 0 {
		fmt.Fprintln(os.Stderr, "-streams must be non-negative")
		os.Exit(1)
	}
	if *streams > 0 && *url == "" {
		fmt.Fprintln(os.Stderr, "-url is required when -streams > 0")
		os.Exit(1)
	}
	if *streams == 0 && *oneshotURL == "" {
		fmt.Fprintln(os.Stderr, "oneshot-only requires -oneshot-url")
		os.Exit(1)
	}
	if *lightConns < 0 || *lightStreams <= 0 || *churnWorkers < 0 || *churnReqs <= 0 || *staggerMs < 0 || *intervalMs < 0 || *churnPauseMs < 0 {
		fmt.Fprintln(os.Stderr, "-light-conns, -churn-workers, -stagger-ms, -interval-ms must be non-negative; -light-streams, -churn-reqs positive")
		os.Exit(1)
	}
	if *churnWorkers > 0 && *churnURL == "" {
		fmt.Fprintln(os.Stderr, "-churn-workers needs -churn-url")
		os.Exit(1)
	}
	if *lightConns > 0 && *url == "" {
		fmt.Fprintln(os.Stderr, "-light-conns needs -url")
		os.Exit(1)
	}
	if *stall && *streams < 2 {
		fmt.Fprintln(os.Stderr, "-stall needs at least two SSE streams")
		os.Exit(1)
	}

	// One http.Client per connection. Go pools one h2 connection per host per
	// Transport, so N Transports is exactly N connections, and -conns 1 keeps
	// the default shape: every stream multiplexed over ONE socket.
	clients := make([]*http.Client, *conns+*lightConns)
	for i := range clients {
		tr := &http.Transport{
			TLSClientConfig:   &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h2"}},
			ForceAttemptHTTP2: true,
			MaxConnsPerHost:   1,
		}
		clients[i] = &http.Client{Transport: tr}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	safety := time.AfterFunc(time.Duration(*seconds+*warmup+30)*time.Second, cancel)
	defer safety.Stop()

	// Heavy streams are 0..streams-1, spread over the first -conns
	// Transports; light streams follow, -light-streams per light Transport.
	total := *streams + *lightConns**lightStreams
	results := make([]result, total)
	var wg sync.WaitGroup
	var ready sync.WaitGroup
	if total > 0 {
		ready.Add(total)
	}
	var measurementStart atomic.Int64
	measurementStart.Store(1<<63 - 1)
	var churnConns, churnN, churnErr atomic.Int64
	var churnLat []time.Duration
	var churnMu sync.Mutex
	// Short connections start first, so they are already interleaving with
	// the long-lived ones in the server's accept order.
	for w := 0; w < *churnWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				tr := &http.Transport{
					TLSClientConfig:   &tls.Config{InsecureSkipVerify: true, NextProtos: []string{"h2"}},
					ForceAttemptHTTP2: true,
					MaxConnsPerHost:   1,
				}
				c := &http.Client{Transport: tr}
				churnConns.Add(1)
				for k := 0; k < *churnReqs && ctx.Err() == nil; k++ {
					req, err := http.NewRequestWithContext(ctx, "GET", *churnURL, nil)
					if err != nil {
						churnErr.Add(1)
						break
					}
					t0 := time.Now()
					resp, err := c.Do(req)
					if err != nil {
						if ctx.Err() == nil {
							churnErr.Add(1)
						}
						break
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					if resp.StatusCode != 200 {
						churnErr.Add(1)
						continue
					}
					if t0.UnixNano() < measurementStart.Load() {
						continue
					}
					churnN.Add(1)
					churnMu.Lock()
					churnLat = append(churnLat, time.Since(t0))
					churnMu.Unlock()
				}
				tr.CloseIdleConnections()
				if *churnPauseMs > 0 {
					select {
					case <-ctx.Done():
					case <-time.After(time.Duration(*churnPauseMs) * time.Millisecond):
					}
				}
			}
		}()
	}
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			readyReported := false
			defer func() {
				if !readyReported {
					ready.Done()
				}
			}()
			r := result{stream: i}
			if i < *streams {
				r.transport = i % *conns
			} else {
				r.light = true
				r.transport = *conns + (i-*streams) / *lightStreams
			}
			// The stalled consumer is stream 0 and only when asked for.
			r.stalled = *stall && i == 0
			if *staggerMs > 0 && r.transport > 0 {
				time.Sleep(time.Duration(r.transport**staggerMs) * time.Millisecond)
			}
			tctx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
				GotConn: func(info httptrace.GotConnInfo) {
					if a, ok := info.Conn.LocalAddr().(*net.TCPAddr); ok {
						r.port = a.Port
					}
				},
			})
			req, err := http.NewRequestWithContext(tctx, "GET", *url, nil)
			if err != nil {
				r.err = err
				results[i] = r
				return
			}
			resp, err := clients[r.transport].Do(req)
			if err != nil {
				r.err = err
				results[i] = r
				return
			}
			defer resp.Body.Close()
			if resp.StatusCode != 200 {
				r.err = fmt.Errorf("status %d", resp.StatusCode)
				results[i] = r
				return
			}
			ready.Done()
			readyReported = true
			if r.stalled {
				// Read nothing after opening: the server's window for this
				// stream fills while every other stream is measured.
				<-ctx.Done()
				results[i] = r
				return
			}
			sc := bufio.NewScanner(resp.Body)
			sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
			var last int64
			for sc.Scan() {
				line := sc.Text()
				if !strings.HasPrefix(line, "data: ") {
					continue
				}
				now := time.Now().UnixNano()
				sent, err := strconv.ParseInt(strings.TrimSpace(line[6:]), 10, 64)
				if err != nil {
					continue
				}
				if sent < measurementStart.Load() {
					continue
				}
				r.events++
				r.latencies = append(r.latencies, time.Duration(now-sent))
				if last != 0 && time.Duration(now-last) > r.maxGap {
					r.maxGap = time.Duration(now - last)
				}
				last = now
			}
			r.lastRecv = last
			// The body ends at our cancel when the window closes. Ending, or
			// erroring, while the context is still live is the server
			// dropping a stream that had already opened.
			if ctx.Err() == nil {
				r.endedEarly = true
				r.scanErr = sc.Err()
			}
			results[i] = r
		}(i)
	}
	ready.Wait()

	var oneshotN atomic.Int64
	var oneshotErr atomic.Int64
	var oneshotLat []time.Duration
	var oneshotMu sync.Mutex
	if *oneshotURL != "" {
		for w := 0; w < *oneshotWorkers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				c := clients[w%len(clients)]
				for {
					if ctx.Err() != nil {
						return
					}
					req, err := http.NewRequestWithContext(ctx, "GET", *oneshotURL, nil)
					if err != nil {
						oneshotErr.Add(1)
						return
					}
					t0 := time.Now()
					resp, err := c.Do(req)
					if err != nil {
						if ctx.Err() != nil {
							return
						}
						oneshotErr.Add(1)
						continue
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					if resp.StatusCode != 200 {
						oneshotErr.Add(1)
						continue
					}
					if t0.UnixNano() < measurementStart.Load() {
						continue
					}
					d := time.Since(t0)
					oneshotN.Add(1)
					oneshotMu.Lock()
					oneshotLat = append(oneshotLat, d)
					oneshotMu.Unlock()
				}
			}(w)
		}
	}

	start := time.Now().Add(time.Duration(*warmup) * time.Second)
	measurementStart.Store(start.UnixNano())
	stop := time.AfterFunc(time.Until(start)+time.Duration(*seconds)*time.Second, cancel)
	if *interruptEnds {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt)
		go func() {
			<-sig
			cancel()
		}()
	}
	wg.Wait()
	stop.Stop()

	var all []time.Duration
	opened, delivered, failed, totalEvents, endedEarly, scanErrs := 0, 0, 0, 0, 0, 0
	shown := 0
	for _, r := range results {
		if r.err != nil {
			failed++
			if shown < 5 {
				fmt.Fprintf(os.Stderr, "%s stream %d failed: %v\n", *label, r.stream, r.err)
				shown++
			}
			continue
		}
		if r.endedEarly {
			endedEarly++
			if r.scanErr != nil {
				scanErrs++
			}
			if shown < 5 {
				fmt.Fprintf(os.Stderr, "%s stream %d ended early after %d events: %v\n", *label, r.stream, r.events, r.scanErr)
				shown++
			}
		}
		opened++
		if r.stalled {
			continue
		}
		if r.events > 0 {
			delivered++
		}
		totalEvents += r.events
		all = append(all, r.latencies...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })

	pct := func(samples []time.Duration, p float64) time.Duration {
		if len(samples) == 0 {
			return 0
		}
		i := int(float64(len(samples)) * p)
		if i >= len(samples) {
			i = len(samples) - 1
		}
		return samples[i]
	}

	if total > 0 {
		fmt.Printf("%-12s streams=%d conns=%d opened=%d delivering=%d failed=%d events=%d ended_early=%d scan_err=%d\n",
			*label, total, *conns+*lightConns, opened, delivered, failed, totalEvents, endedEarly, scanErrs)
		if len(all) == 0 {
			fmt.Printf("%-12s NO EVENTS — SSE delivered nothing while the connection was live\n", *label)
			os.Exit(1)
		}
		fmt.Printf("%-12s sse latency p50=%v p99=%v max=%v\n",
			*label, pct(all, 0.50).Round(time.Microsecond), pct(all, 0.99).Round(time.Microsecond), all[len(all)-1].Round(time.Microsecond))
		printFairness(*label, results, *seconds, *intervalMs, measurementStart.Load()+int64(*seconds)*int64(time.Second))
	} else {
		fmt.Printf("%-12s oneshot-only conns=%d workers=%d\n", *label, *conns, *oneshotWorkers)
	}

	if *churnWorkers > 0 {
		sort.Slice(churnLat, func(i, j int) bool { return churnLat[i] < churnLat[j] })
		fmt.Printf("%-12s churn conns=%d ok=%d err=%d p50=%v p99=%v max=%v\n",
			*label, churnConns.Load(), churnN.Load(), churnErr.Load(),
			pct(churnLat, 0.50).Round(time.Microsecond),
			pct(churnLat, 0.99).Round(time.Microsecond),
			pct(churnLat, 1.0).Round(time.Microsecond))
	}

	if *oneshotURL != "" {
		n := oneshotN.Load()
		sort.Slice(oneshotLat, func(i, j int) bool { return oneshotLat[i] < oneshotLat[j] })
		rps := float64(n) / float64(*seconds)
		fmt.Printf("%-12s oneshot ok=%d err=%d rps=%.0f p50=%v p99=%v max=%v\n",
			*label, n, oneshotErr.Load(), rps,
			pct(oneshotLat, 0.50).Round(time.Microsecond),
			pct(oneshotLat, 0.99).Round(time.Microsecond),
			pct(oneshotLat, 1.0).Round(time.Microsecond))
		if n == 0 {
			fmt.Printf("%-12s NO ONESHOTS — ingest did not complete a request while SSE was live\n", *label)
			os.Exit(1)
		}
	}

	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		fmt.Fprintf(os.Stderr, "getrusage: %v\n", err)
		os.Exit(1)
	}
	user := time.Duration(ru.Utime.Nano())
	sys := time.Duration(ru.Stime.Nano())
	fmt.Printf("%-12s client CPU=%.2fs (user %.2fs, sys %.2fs)\n", *label, (user + sys).Seconds(), user.Seconds(), sys.Seconds())
}

// printFairness reports the slowest stream and each TCP connection, over the
// streams that opened and were read (the stalled one is excluded).
func printFairness(label string, results []result, seconds, intervalMs int, windowEnd int64) {
	var evs []int
	var gapMax time.Duration
	// A stream that goes silent has no later event to close a gap, so the
	// silence from its last event (or from the window start, if it never
	// delivered) to the window end counts as a gap too. `stopped` counts the
	// streams that were silent for the last second or more of the window.
	stopped := 0
	windowStart := windowEnd - int64(seconds)*int64(time.Second)
	type connAgg struct {
		light                  bool
		streams, deliv, events int
		lat                    []time.Duration
	}
	conns := map[int]*connAgg{}
	var order []int
	for _, r := range results {
		if r.err != nil || r.stalled {
			continue
		}
		evs = append(evs, r.events)
		if r.maxGap > gapMax {
			gapMax = r.maxGap
		}
		from := max(r.lastRecv, windowStart)
		if tail := time.Duration(windowEnd - from); tail > gapMax {
			gapMax = tail
		}
		if windowEnd-from >= int64(time.Second) {
			stopped++
		}
		c := conns[r.port]
		if c == nil {
			c = &connAgg{light: r.light}
			conns[r.port] = c
			order = append(order, r.port)
		}
		c.streams++
		if r.events > 0 {
			c.deliv++
		}
		c.events += r.events
		c.lat = append(c.lat, r.latencies...)
	}
	if len(evs) == 0 {
		return
	}
	sort.Ints(evs)
	expected := "na"
	if intervalMs > 0 {
		expected = strconv.Itoa(seconds * 1000 / intervalMs)
	}
	fmt.Printf("%-12s sse fair ev_min=%d ev_p50=%d ev_max=%d expected=%s gap_max=%v stopped=%d\n",
		label, evs[0], evs[len(evs)/2], evs[len(evs)-1], expected, gapMax.Round(time.Microsecond), stopped)
	sort.Ints(order)
	var b strings.Builder
	var heavyP50, heavyP99, lightP99 time.Duration
	nHeavy, nLight := 0, 0
	for _, port := range order {
		c := conns[port]
		sort.Slice(c.lat, func(i, j int) bool { return c.lat[i] < c.lat[j] })
		p50, p99 := time.Duration(0), time.Duration(0)
		if len(c.lat) > 0 {
			p50 = c.lat[len(c.lat)/2]
			p99 = c.lat[min(len(c.lat)-1, int(float64(len(c.lat))*0.99))]
		}
		kind := "h"
		if c.light {
			kind = "l"
			nLight++
			lightP99 = max(lightP99, p99)
		} else {
			nHeavy++
			heavyP50 = max(heavyP50, p50)
			heavyP99 = max(heavyP99, p99)
		}
		fmt.Fprintf(&b, " %d:%s:%d/%d:%d:%d:%d", port, kind, c.deliv, c.streams, c.events, p50.Microseconds(), p99.Microseconds())
	}
	fmt.Printf("%-12s sse conns n=%d heavy=%d light=%d heavy_worst_p50us=%d heavy_worst_p99us=%d light_worst_p99us=%d [port:kind:delivering/streams:events:p50us:p99us]%s\n",
		label, len(order), nHeavy, nLight, heavyP50.Microseconds(), heavyP99.Microseconds(), lightP99.Microseconds(), b.String())
}
